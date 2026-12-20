//! Compile product pages into immutable inode rows. No product call holds a transaction.
use super::*;
use crate::{
    DerivedDirectory, DerivedEntry, DerivedPage, DerivedRootAppend, DerivedTarget, Entry,
    MAX_DERIVED_CURSOR_BYTES, MAX_DERIVED_PAGE_BYTES, MAX_PAGE, catalog,
    entities::{derived_identity, vfs_link_override, vfs_subtree},
};
use sea_orm::{
    ActiveModelTrait,
    sea_query::{Alias, Asterisk, Cond, IntoIden, TableRef},
};
use std::collections::{BTreeMap, BTreeSet};

struct Identity<'a> {
    key: String,
    access: Option<&'a [u8]>,
}

// `["directory-hex",""]` adds 20 bytes of JSON framing around 2 lowercase hex bytes per raw byte.
const DIRECTORY_HEX_FRAMING_BYTES: usize = r#"["directory-hex",""]"#.len();
const MAX_DIRECTORY_HEX_RAW_BYTES: usize = (MAX_KEY_RECORD_BYTES - DIRECTORY_HEX_FRAMING_BYTES) / 2;

const _: () = assert!(crate::MAX_DERIVED_KEY_BYTES <= MAX_DIRECTORY_HEX_RAW_BYTES);

fn hex_bytes(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

/// Canonical, strictly injective directory identity key encoding within `max_record_bytes`:
/// - Valid UTF-8 whose JSON `["directory-utf8","<str>"]` fits in `max_record_bytes`
///   uses `"directory-utf8"`.
/// - Otherwise (invalid UTF-8, or UTF-8 whose JSON escaping exceeds `max_record_bytes`,
///   such as 16 KiB of `\u00xx` control characters) uses lowercase `"directory-hex"`.
///
/// Disjoint tag prefixes ensure no two distinct byte slices ever collide.
pub(crate) fn encode_directory_identity_key(
    raw: &[u8],
    max_record_bytes: usize,
) -> CatalogResult<String> {
    if let Ok(text) = std::str::from_utf8(raw) {
        match encode_bounded(&("directory-utf8", text), max_record_bytes) {
            Ok(encoded) => return Ok(encoded),
            Err(CatalogError::Capacity) => {}
            Err(error) => return Err(error),
        }
    }
    let max_hex_raw = max_record_bytes.saturating_sub(DIRECTORY_HEX_FRAMING_BYTES) / 2;
    if raw.len() > max_hex_raw {
        return Err(CatalogError::Capacity);
    }
    encode_bounded(&("directory-hex", hex_bytes(raw)), max_record_bytes)
}

fn identity(value: &DerivedTarget) -> CatalogResult<Identity<'_>> {
    let mut access = None;
    let key = match value {
        DerivedTarget::Directory(key) => {
            key.validate()?;
            encode_directory_identity_key(&key.key, MAX_KEY_RECORD_BYTES)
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
/// Returns `(file_ids, existed_before)` so callers can skip version lookups for newly invented IDs.
async fn identities(
    tx: &DatabaseTransaction,
    mount: &str,
    keys: &[Identity<'_>],
    first: i64,
) -> CatalogResult<(Vec<i64>, Vec<bool>)> {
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
    let mut fresh_hashes = BTreeSet::new();
    let mut ids = Vec::with_capacity(keys.len());
    let mut existed = Vec::with_capacity(keys.len());
    for (offset, (hash, key)) in hashes.iter().zip(keys).enumerate() {
        if let Some((saved, access, id)) = known.get(hash) {
            if saved != &key.key || access.as_deref() != key.access {
                return Err(CatalogError::Conflict);
            }
            ids.push(*id);
            existed.push(!fresh_hashes.contains(hash));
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
            fresh_hashes.insert(hash.clone());
            ids.push(id);
            existed.push(false);
        }
    }
    if !fresh.is_empty() {
        derived_identity::Entity::insert_many(fresh)
            .exec_without_returning(tx)
            .await?;
    }
    Ok((ids, existed))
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
    let file_id = identities(tx, mount, &[key], inode).await?.0[0];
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

#[derive(Clone)]
struct DirectoryWork {
    directory: DerivedDirectory,
    inode: i64,
    file_id: i64,
    depth: usize,
    position: i64,
    after: String,
    compile_subtree: bool,
    prior_children: Option<(i64, i64)>,
}

pub(super) struct Reuse<'a> {
    pub generation: i64,
    pub root_inode: i64,
    pub dirty_directories: &'a BTreeSet<Vec<u8>>,
    pub dirty_subtrees: &'a BTreeSet<Vec<u8>>,
    pub root_append: Option<&'a DerivedRootAppend>,
}

/// Verify that every explicitly dirty directory reachable in the previous
/// generation has every intermediate ancestor up to the boundary root covered
/// by `dirty_directories` (or by an ancestor in `dirty_subtrees`), so CoW
/// reuse can never silently graft an unchanged intermediate subtree containing
/// a dirty descendant.
pub(super) async fn validate_dirty_ancestor_coverage(
    db: &impl ConnectionTrait,
    mount: &str,
    previous_gen: i64,
    previous_root_inode: i64,
    root_key: &[u8],
    dirty_directories: &BTreeSet<Vec<u8>>,
    dirty_subtrees: &BTreeSet<Vec<u8>>,
) -> CatalogResult<()> {
    if dirty_subtrees.contains(root_key) {
        return Ok(());
    }
    let mut key_by_hash: BTreeMap<String, (String, &Vec<u8>)> = BTreeMap::new();
    for raw in dirty_directories {
        DerivedDirectory { key: raw.clone() }.validate()?;
        let encoded = encode_directory_identity_key(raw, MAX_KEY_RECORD_BYTES)?;
        let hash = blake3::hash(encoded.as_bytes()).to_hex().to_string();
        if let Some((existing, _)) = key_by_hash.insert(hash, (encoded.clone(), raw))
            && existing != encoded
        {
            return Err(CatalogError::Conflict);
        }
    }
    let hashes: Vec<String> = key_by_hash.keys().cloned().collect();
    let mut dirty_file_ids: BTreeSet<i64> = BTreeSet::new();
    let mut dirty_subtree_file_ids: BTreeSet<i64> = BTreeSet::new();
    let mut check_targets: Vec<i64> = Vec::new();
    for chunk in hashes.chunks(400) {
        let rows = derived_identity::Entity::find()
            .filter(derived_identity::Column::MountId.eq(mount))
            .filter(derived_identity::Column::KeyHash.is_in(chunk.iter()))
            .all(db)
            .await?;
        for row in rows {
            if let Some((expected_key, raw)) = key_by_hash.get(&row.key_hash)
                && &row.key == expected_key
            {
                dirty_file_ids.insert(row.file_id);
                if dirty_subtrees.contains(*raw) {
                    dirty_subtree_file_ids.insert(row.file_id);
                }
                if raw.as_slice() != root_key {
                    check_targets.push(row.file_id);
                }
            }
        }
    }
    for file_id in check_targets {
        let reachable = shared::find_reachable_dirs_by_file_id(
            db,
            mount,
            previous_gen,
            previous_root_inode,
            file_id,
        )
        .await?;
        for row in reachable {
            let mut ancestors = Vec::new();
            let mut cur_gen = row.generation_sequence;
            let mut cur_parent = row.parent_inode;
            let mut reached_root = false;
            for _ in 0..crate::MAX_DEPTH {
                if cur_gen == previous_gen && cur_parent == previous_root_inode {
                    reached_root = true;
                    break;
                }
                let parent =
                    shared::resolve_parent_row(db, mount, previous_gen, cur_gen, cur_parent)
                        .await?;
                ancestors.push(parent.file_id);
                cur_gen = parent.generation_sequence;
                cur_parent = parent.parent_inode;
            }
            if !reached_root {
                return Err(CatalogError::Capacity);
            }
            for ancestor_file_id in ancestors.into_iter().rev() {
                if dirty_subtree_file_ids.contains(&ancestor_file_id) {
                    break;
                }
                if !dirty_file_ids.contains(&ancestor_file_id) {
                    return Err(CatalogError::Invalid);
                }
            }
        }
    }
    Ok(())
}

// Retain only link metadata already proven reachable while resolving file versions.
// A new singleton can still be an alias of a file in a shared, older slice.
struct PriorLinks {
    remaining: i64,
    uniform_stored: Option<i64>,
    changed: bool,
}

pub(super) struct CompileResult {
    prior_links: BTreeMap<i64, PriorLinks>,
    pub total: u32,
    pub dir_subtree_nodes: BTreeMap<i64, i64>,
    pub shared_targets: BTreeSet<(i64, i64)>,
}

pub(crate) const MAX_BATCH_PAGES: usize = 128;
pub(crate) const MAX_BATCH_ENTRIES: usize = 2_048;
const MAX_BATCH_BYTES: usize = 4 * 1024 * 1024;

fn add_descendants(
    dir_parent: &BTreeMap<i64, i64>,
    dir_subtree_nodes: &mut BTreeMap<i64, i64>,
    root_inode: i64,
    mut current_inode: i64,
    delta: i64,
) -> CatalogResult<()> {
    if delta == 0 {
        return Ok(());
    }
    while current_inode != root_inode {
        let slot = dir_subtree_nodes.entry(current_inode).or_insert(0);
        *slot = slot.checked_add(delta).ok_or(CatalogError::Capacity)?;
        let Some(&parent) = dir_parent.get(&current_inode) else {
            break;
        };
        current_inode = parent;
    }
    Ok(())
}

#[derive(Default)]
struct SharedSlices {
    roots: BTreeSet<(i64, i64)>,
    ancestors: BTreeSet<(i64, i64)>,
}

impl SharedSlices {
    fn overlaps(&self, slice: (i64, i64), ancestors: &[(i64, i64)]) -> bool {
        self.ancestors.contains(&slice) || ancestors.iter().any(|anc| self.roots.contains(anc))
    }

    fn record(&mut self, slice: (i64, i64), ancestors: Vec<(i64, i64)>) {
        self.roots.insert(slice);
        self.ancestors.extend(ancestors);
    }

    fn extend_from(&mut self, other: Self) {
        self.roots.extend(other.roots);
        self.ancestors.extend(other.ancestors);
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Compilation shares one metrics record with finalization."
)]
pub(super) async fn compile(
    catalog: &CatalogStore,
    header: &derived::Model,
    binding: &DerivedBinding,
    reuse: Option<&Reuse<'_>>,
    version_source: Option<(i64, i64)>,
    snapshot: Option<&DerivedSnapshot<'_>>,
    check: &(dyn Fn() -> CatalogResult<()> + Sync),
    metrics: &mut BuildMetrics,
) -> CatalogResult<CompileResult> {
    let namespace = snapshot
        .map(|source| source.reader.as_ref())
        .or(catalog.derived_namespace.as_deref())
        .ok_or(CatalogError::Unsupported)?;
    // Planning a pinned refresh can take long enough for an edit to invalidate
    // the snapshot before reservation. Reject it before reading product pages.
    let mut checked = binding.input.clone();
    if header.dirty_head != header.input_head {
        let tx = catalog.attribute_read_snapshot().await?;
        let result = check_input(&tx, &checked, snapshot.is_some()).await;
        checked.version = sql::finish(tx, result).await?;
    }
    let db = catalog.read_connection()?;
    let root = sql::entry(db, &header.mount_id, OccurrenceId(header.root_inode as u64)).await?;
    let depth = graph::ancestors(db, &header.mount_id, OccurrenceId(header.parent as u64))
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
            .is_some_and(|old| old.dirty_subtrees.contains(&binding.plan.root.key)),
        prior_children: reuse.map(|old| (old.generation, old.root_inode)),
    }];
    check()?;
    let root_entries = match reuse {
        Some(source) if source.root_append.is_some() => {
            Some(merge_root(catalog, &header.mount_id, source).await?)
        }
        _ => None,
    };
    let mut total = 0u32;
    let mut prior_links = BTreeMap::new();
    let mut shared_slices = SharedSlices::default();
    let mut dir_parent = BTreeMap::new();
    let mut dir_subtree_nodes = BTreeMap::new();
    while !stack.is_empty() {
        let mut batch: Vec<(DirectoryWork, DerivedPage, Option<Vec<bool>>)> = Vec::new();
        let mut count = 0;
        let mut bytes = 0;
        // Product pages may read through this same single-connection pool, so
        // collect a large bounded batch before opening one write transaction.
        // Keeping sibling directories and continuation pages in the same batch
        // avoids per-directory fsyncs and WAL write amplification.
        while batch.len() < MAX_BATCH_PAGES
            && count + MAX_PAGE as usize <= MAX_BATCH_ENTRIES
            && bytes < MAX_BATCH_BYTES
        {
            check()?;
            let Some(work) = stack.pop() else { break };
            let (page, semantic_flags) = if work.directory == binding.plan.root
                && let Some(entries) = &root_entries
            {
                let start = usize::try_from(work.position).map_err(|_| CatalogError::Capacity)?;
                let end = (start + MAX_PAGE as usize).min(entries.len());
                let slice = entries.get(start..end).ok_or(CatalogError::Invalid)?;
                let mut page_entries = Vec::with_capacity(slice.len());
                let mut flags = Vec::with_capacity(slice.len());
                for (entry, semantic) in slice {
                    page_entries.push(entry.clone());
                    flags.push(*semantic);
                }
                metrics.merged_root_pages += 1;
                (
                    DerivedPage {
                        entries: page_entries,
                        through: end.to_string(),
                        has_more: end < entries.len(),
                    },
                    Some(flags),
                )
            } else {
                let read = Instant::now();
                let page = namespace
                    .page(binding, &work.directory, &work.after, MAX_PAGE)
                    .await;
                metrics.page_time += read.elapsed();
                metrics.product_pages += 1;
                (page?, None)
            };
            if page.entries.len() > MAX_PAGE as usize
                || page.through.len() > MAX_DERIVED_CURSOR_BYTES
                || (page.has_more && page.through == work.after)
            {
                return Err(CatalogError::Invalid);
            }
            let encoded_bytes = encode_bounded(&page, MAX_DERIVED_PAGE_BYTES)?.len();
            bytes += encoded_bytes;
            metrics.encoded_page_bytes += encoded_bytes as u64;
            metrics.page_entries += page.entries.len() as u64;
            count += page.entries.len();
            if page.has_more {
                let mut continuation = work.clone();
                continuation.position += page.entries.len() as i64;
                continuation.after = page.through.clone();
                stack.push(continuation);
            }
            batch.push((work, page, semantic_flags));
        }
        check()?;
        let mut children = Vec::new();
        if count > 0 {
            let begin = Instant::now();
            let tx = catalog.begin().await;
            metrics.begin_time += begin.elapsed();
            let tx = tx?;
            let write = Instant::now();
            let result = async {
                check()?;
                let active = derived::Entity::find_by_id((
                    header.mount_id.clone(),
                    header.generation_id.clone(),
                ))
                .select_only()
                .column(derived::Column::Phase)
                .into_tuple::<String>()
                .one(&tx)
                .await?;
                if active.as_deref() != Some("preparing") {
                    return Err(CatalogError::Conflict);
                }
                // Reuse the batch transaction and inspect only changes since
                // the last successful check, before allocating any more rows.
                checked.version = check_input(&tx, &checked, snapshot.is_some()).await?;
                let mut next_inode =
                    catalog::allocate_many(&tx, &header.mount_id, count as i64).await?;
                let revision = sql::number(sql::revision(&tx).await?)?;
                let at = crate::native::now_ns()?;
                let mut batch_children = Vec::new();
                let mut batch_shared_nodes = 0u64;
                let mut batch_shared = SharedSlices::default();
                let mut batch_dir_parents = Vec::new();
                let mut batch_deltas = Vec::new();
                for (work, page, semantic_flags) in &batch {
                    if !page.entries.is_empty() {
                        let first = next_inode;
                        next_inode += page.entries.len() as i64;
                        let outcome = append_derived_vfs_entries(
                            &tx,
                            header,
                            work,
                            &page.entries,
                            semantic_flags.as_deref(),
                            first,
                            revision,
                            at,
                            reuse,
                            version_source,
                            &shared_slices,
                            &mut batch_shared,
                            &mut prior_links,
                        )
                        .await?;
                        let work_delta = (page.entries.len() as i64)
                            .checked_add(outcome.shared_nodes)
                            .ok_or(CatalogError::Capacity)?;
                        batch_deltas.push((work.inode, work_delta));
                        batch_shared_nodes = batch_shared_nodes
                            .checked_add(
                                u64::try_from(outcome.shared_nodes)
                                    .map_err(|_| CatalogError::Capacity)?,
                            )
                            .ok_or(CatalogError::Capacity)?;
                        for child in &outcome.dirty_children {
                            batch_dir_parents.push((child.inode, work.inode));
                        }
                        batch_children.extend(outcome.dirty_children);
                    }
                }
                Ok((
                    batch_children,
                    batch_shared_nodes,
                    batch_shared,
                    batch_dir_parents,
                    batch_deltas,
                ))
            }
            .await;
            let committed = sql::finish(tx, result).await;
            metrics.batch_write_time += write.elapsed();
            let (batch_children, batch_shared_nodes, batch_shared, batch_dir_parents, batch_deltas) =
                committed?;
            metrics.committed_batches += 1;
            metrics.written_rows += count as u64;
            metrics.shared_subtrees += batch_shared.roots.len();
            metrics.shared_nodes += batch_shared_nodes;
            // Let waiting native FSKit/management tasks acquire the single SQLite pool connection.
            tokio::task::yield_now().await;
            shared_slices.extend_from(batch_shared);
            for (child_inode, parent_inode) in batch_dir_parents {
                dir_parent.insert(child_inode, parent_inode);
            }
            for (parent_inode, delta) in batch_deltas {
                add_descendants(
                    &dir_parent,
                    &mut dir_subtree_nodes,
                    header.root_inode,
                    parent_inode,
                    delta,
                )?;
            }
            let added = u32::try_from(count as u64 + batch_shared_nodes)
                .map_err(|_| CatalogError::Capacity)?;
            total = total.checked_add(added).ok_or(CatalogError::Capacity)?;
            children = batch_children;
        }
        stack.extend(children.into_iter().rev());
    }
    Ok(CompileResult {
        prior_links,
        total,
        dir_subtree_nodes,
        shared_targets: shared_slices.roots,
    })
}

async fn merge_root(
    catalog: &CatalogStore,
    mount: &str,
    source: &Reuse<'_>,
) -> CatalogResult<Vec<(DerivedEntry, bool)>> {
    let append = source.root_append.ok_or(CatalogError::Invalid)?;
    let rows = vfs_entry::Entity::find()
        .select_only()
        .column(vfs_entry::Column::Kind)
        .column(vfs_entry::Column::Name)
        .column(vfs_entry::Column::ProductKey)
        .column(vfs_entry::Column::MtimeNs)
        .column(vfs_entry::Column::SemanticMtime)
        .filter(vfs_entry::Column::MountId.eq(mount))
        .filter(vfs_entry::Column::GenerationSequence.eq(source.generation))
        .filter(vfs_entry::Column::ParentInode.eq(source.root_inode))
        .into_tuple::<(i32, String, Vec<u8>, i64, bool)>()
        .all(catalog.read_connection()?)
        .await?;
    let mut children = BTreeMap::new();
    for (kind, name, key, mtime_ns, semantic_mtime) in rows {
        if kind != 1 {
            return Err(CatalogError::Invalid);
        }
        children.insert(
            name.clone(),
            (
                DerivedEntry {
                    identity: key.clone(),
                    name,
                    target: DerivedTarget::Directory(DerivedDirectory { key }),
                    mtime_ns: Some(mtime_ns),
                },
                semantic_mtime,
            ),
        );
    }
    for entry in &append.entries {
        if entry.mtime_ns.is_some_and(|ns| ns < 0) {
            return Err(CatalogError::Invalid);
        }
        let DerivedTarget::Directory(directory) = &entry.target else {
            return Err(CatalogError::Invalid);
        };
        if !source.dirty_directories.contains(&directory.key)
            || children
                .get(&entry.name)
                .is_some_and(|(old, _)| old.target != entry.target)
        {
            return Err(CatalogError::Invalid);
        }
        children.insert(
            entry.name.clone(),
            (entry.clone(), entry.mtime_ns.is_some()),
        );
    }
    let mut keys = BTreeSet::new();
    let mut entries = Vec::with_capacity(children.len());
    for (child, semantic) in children.into_values() {
        let DerivedTarget::Directory(directory) = &child.target else {
            return Err(CatalogError::Invalid);
        };
        if !keys.insert(directory.key.clone()) {
            return Err(CatalogError::Conflict);
        }
        entries.push((child, semantic));
    }
    if append.direction == weft_storage::items::ItemSortDirection::Desc {
        entries.reverse();
    }
    Ok(entries)
}

#[derive(Clone)]
struct FileVersion {
    incarnation: i64,
    bytes: weft_storage::items::ItemFile,
    mtime_ns: i64,
    semantic_mtime: bool,
    revision: i64,
}

fn file_version_from_model(row: &vfs_entry::Model) -> CatalogResult<FileVersion> {
    let (Some(hash), Some(size), Some(media_type)) = (&row.cas_hash, row.size, &row.media_type)
    else {
        return Err(CatalogError::Schema);
    };
    if size < 0 {
        return Err(CatalogError::Schema);
    }
    Ok(FileVersion {
        incarnation: row.native_incarnation,
        bytes: weft_storage::items::ItemFile {
            hash: hash.clone(),
            size: size as u64,
            media_type: media_type.clone(),
        },
        mtime_ns: row.mtime_ns,
        semantic_mtime: row.semantic_mtime,
        revision: row.revision,
    })
}

async fn load_own_file_versions(
    tx: &DatabaseTransaction,
    mount: &str,
    sequence: i64,
    file_ids: &[i64],
) -> CatalogResult<BTreeMap<i64, FileVersion>> {
    if file_ids.is_empty() {
        return Ok(BTreeMap::new());
    }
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
        .all(tx)
        .await?
    {
        versions.insert(row.file_id, file_version_from_model(&row)?);
    }
    Ok(versions)
}

struct AppendOutcome {
    dirty_children: Vec<DirectoryWork>,
    shared_nodes: i64,
}

#[allow(clippy::too_many_arguments)]
async fn append_derived_vfs_entries(
    tx: &DatabaseTransaction,
    header: &derived::Model,
    work: &DirectoryWork,
    entries: &[DerivedEntry],
    semantic_flags: Option<&[bool]>,
    first: i64,
    revision: i64,
    at: i64,
    reuse: Option<&Reuse<'_>>,
    version_source: Option<(i64, i64)>,
    committed_shared: &SharedSlices,
    batch_shared: &mut SharedSlices,
    prior_links: &mut BTreeMap<i64, PriorLinks>,
) -> CatalogResult<AppendOutcome> {
    let mount = &header.mount_id;
    let mut names = BTreeSet::new();
    let mut bindings = BTreeSet::new();
    let mut keys = Vec::with_capacity(entries.len());
    let mut canonical = Vec::new();
    for entry in entries {
        if entry.identity.is_empty()
            || entry.identity.len() > crate::MAX_DERIVED_KEY_BYTES
            || entry.mtime_ns.is_some_and(|ns| ns < 0)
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
    let (file_ids, existed_before) = identities(tx, mount, &keys, first).await?;
    let mut item_keys = BTreeMap::new();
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

    // Look up prior directory backing slices for CoW sharing and recursive dirty tracking.
    let mut prior_dirs: BTreeMap<i64, (i64, i64, i64)> = BTreeMap::new();
    if let Some(reuse) = reuse {
        let dir_file_ids: Vec<i64> = entries
            .iter()
            .zip(&file_ids)
            .filter_map(|(entry, &fid)| {
                matches!(entry.target, DerivedTarget::Directory(_)).then_some(fid)
            })
            .collect();
        if !dir_file_ids.is_empty() {
            if let Some((prev_gen, prev_parent)) = work.prior_children {
                for chunk in dir_file_ids.chunks(400) {
                    let mut rows: Vec<(i64, i64, i64, i64, i64)> = vfs_entry::Entity::find()
                        .select_only()
                        .columns([
                            vfs_entry::Column::ChildInode,
                            vfs_entry::Column::FileId,
                            vfs_entry::Column::ChildrenGen,
                            vfs_entry::Column::ChildrenParentInode,
                            vfs_entry::Column::SubtreeNodes,
                        ])
                        .filter(vfs_entry::Column::MountId.eq(mount))
                        .filter(vfs_entry::Column::GenerationSequence.eq(prev_gen))
                        .filter(vfs_entry::Column::ParentInode.eq(prev_parent))
                        .filter(vfs_entry::Column::Kind.eq(1))
                        .filter(vfs_entry::Column::FileId.is_in(chunk.iter().copied()))
                        .into_tuple()
                        .all(tx)
                        .await?;
                    rows.sort_unstable_by_key(|row| row.0);
                    for (_, fid, cgen, cparent, nodes) in rows {
                        prior_dirs.entry(fid).or_insert((cgen, cparent, nodes));
                    }
                }
            }
            // Fallback for directories that moved parents since `reuse.generation`.
            for &fid in &dir_file_ids {
                if !prior_dirs.contains_key(&fid)
                    && let Some(old) = shared::find_reachable_dirs_by_file_id(
                        tx,
                        mount,
                        reuse.generation,
                        reuse.root_inode,
                        fid,
                    )
                    .await?
                    .into_iter()
                    .next()
                {
                    prior_dirs.insert(
                        fid,
                        (
                            old.children_gen,
                            old.children_parent_inode,
                            old.subtree_nodes,
                        ),
                    );
                }
            }
        }
    }

    let existing_file_entry_ids: Vec<i64> = entries
        .iter()
        .zip(&file_ids)
        .zip(&existed_before)
        .filter_map(|((entry, &fid), &existed)| {
            (existed && !matches!(entry.target, DerivedTarget::Directory(_))).then_some(fid)
        })
        .collect();
    let mut prior_files = BTreeMap::new();
    let mut current_files = BTreeMap::new();
    if !existing_file_entry_ids.is_empty() {
        // Fetch one representative per hard-linked file across the previous
        // generation (including full refreshes and clean subtrees on older slabs).
        if let Some((prev_gen, prev_root)) = version_source {
            let reachable = shared::find_reachable_files(
                tx,
                mount,
                prev_gen,
                prev_root,
                &existing_file_entry_ids,
            )
            .await?;
            for (fid, info) in reachable {
                if reuse.is_some() {
                    prior_links.entry(fid).or_insert(PriorLinks {
                        remaining: info.count,
                        uniform_stored: info.uniform_stored_link_count,
                        changed: false,
                    });
                }
                prior_files.insert(fid, file_version_from_model(&info.representative)?);
            }
        }
        current_files =
            load_own_file_versions(tx, mount, header.gen_seq, &existing_file_entry_ids).await?;
    }

    let mut dirty_children = Vec::new();
    let mut rows = Vec::with_capacity(entries.len());
    let mut subtrees = Vec::new();
    let mut shared_nodes = 0i64;
    for (offset, (entry, file_id)) in entries.iter().zip(file_ids).enumerate() {
        let inode = first + offset as i64;
        let mut entry_revision = revision;
        let mtime_ns;
        let mut semantic_mtime = semantic_flags.map_or(entry.mtime_ns.is_some(), |f| f[offset]);
        let mut children_gen = 0i64;
        let mut children_parent_inode = 0i64;
        let mut subtree_nodes = 0i64;
        let (kind, canonical_id, native_incarnation, hash, size, media) = match &entry.target {
            DerivedTarget::Directory(directory) => {
                if work.depth + 1 >= crate::MAX_DEPTH {
                    return Err(CatalogError::Capacity);
                }
                mtime_ns = entry.mtime_ns.unwrap_or(at);
                let is_clean = reuse.is_some_and(|old| {
                    !work.compile_subtree
                        && !old.dirty_directories.contains(&directory.key)
                        && !old.dirty_subtrees.contains(&directory.key)
                });
                let prior = prior_dirs.get(&file_id).copied();
                let mut shared = false;
                if is_clean
                    && let Some(old) = reuse
                    && let Some((src_gen, src_parent, src_nodes)) = prior
                {
                    if src_nodes == 0 {
                        children_gen = header.gen_seq;
                        children_parent_inode = inode;
                        subtree_nodes = 0;
                        shared = true;
                    } else {
                        let slice = (src_gen, src_parent);
                        let ancestors = shared::slice_ancestors(
                            tx,
                            mount,
                            old.generation,
                            old.root_inode,
                            src_gen,
                            src_parent,
                        )
                        .await?;
                        if !committed_shared.overlaps(slice, &ancestors)
                            && !batch_shared.overlaps(slice, &ancestors)
                        {
                            children_gen = src_gen;
                            children_parent_inode = src_parent;
                            subtree_nodes = src_nodes;
                            shared_nodes = shared_nodes
                                .checked_add(src_nodes)
                                .ok_or(CatalogError::Capacity)?;
                            batch_shared.record(slice, ancestors);
                            subtrees.push(vfs_subtree::Model {
                                mount_id: mount.clone(),
                                owner_gen: header.gen_seq,
                                owner_inode: inode,
                                source_gen: src_gen,
                                source_parent_inode: src_parent,
                                committed: false,
                            });
                            shared = true;
                        }
                    }
                }
                if !shared {
                    children_gen = header.gen_seq;
                    children_parent_inode = inode;
                    dirty_children.push(DirectoryWork {
                        directory: directory.clone(),
                        inode,
                        file_id,
                        depth: work.depth + 1,
                        position: 0,
                        after: String::new(),
                        compile_subtree: work.compile_subtree
                            || reuse.is_some_and(|old| old.dirty_subtrees.contains(&directory.key)),
                        prior_children: prior.map(|(g, p, _)| (g, p)),
                    });
                }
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
                            mtime_ns: entry.mtime_ns.unwrap_or(at),
                            semantic_mtime: entry.mtime_ns.is_some(),
                            revision,
                        },
                    };
                    current_files.insert(file_id, resolved.clone());
                    resolved
                };
                if let Some(links) = prior_links.get_mut(&file_id)
                    && let Some(prior) = prior_files.get(&file_id)
                {
                    links.changed |=
                        prior.incarnation != version.incarnation || prior.bytes != version.bytes;
                }
                mtime_ns = version.mtime_ns;
                semantic_mtime = version.semantic_mtime;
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
            semantic_mtime,
            revision: entry_revision,
            link_count: 1,
            children_gen,
            children_parent_inode,
            subtree_nodes,
        });
    }
    insert_entries(tx, &rows).await?;
    insert_subtrees(tx, &subtrees).await?;
    Ok(AppendOutcome {
        dirty_children,
        shared_nodes,
    })
}

async fn insert_entries(tx: &DatabaseTransaction, rows: &[vfs_entry::Model]) -> CatalogResult<()> {
    // Forty rows of twenty-four bound columns fit the portable 999-variable SQLite ceiling.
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

async fn insert_subtrees(
    tx: &DatabaseTransaction,
    rows: &[vfs_subtree::Model],
) -> CatalogResult<()> {
    for chunk in rows.chunks(120) {
        vfs_subtree::Entity::insert_many(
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

pub(super) async fn persist_subtree_nodes(
    tx: &DatabaseTransaction,
    mount: &str,
    counts: &BTreeMap<i64, i64>,
) -> CatalogResult<()> {
    let updates: Vec<(i64, i64)> = counts
        .iter()
        .filter_map(|(&inode, &nodes)| (nodes > 0).then_some((inode, nodes)))
        .collect();
    for chunk in updates.chunks(256) {
        let query = Query::update()
            .table(vfs_entry::Entity)
            .value(
                vfs_entry::Column::SubtreeNodes,
                sql::col("counts", "column2"),
            )
            .from(TableRef::ValuesList(
                chunk
                    .iter()
                    .map(|&(inode, nodes)| {
                        sea_orm::sea_query::ValueTuple::Two(inode.into(), nodes.into())
                    })
                    .collect(),
                Alias::new("counts").into_iden(),
            ))
            .and_where(vfs_entry::Column::MountId.eq(mount))
            .and_where(
                sql::col("weft_mount_vfs_entry", "child_inode").eq(sql::col("counts", "column1")),
            )
            .to_owned();
        if tx.execute(&query).await?.rows_affected() != chunk.len() as u64 {
            return Err(CatalogError::Schema);
        }
    }
    Ok(())
}

async fn check_own_link_conflicts(
    tx: &DatabaseTransaction,
    mount: &str,
    sequence: i64,
    ids: &[i64],
) -> CatalogResult<()> {
    let conflicts = Query::select()
        .column(vfs_entry::Column::FileId)
        .from(vfs_entry::Entity)
        .and_where(vfs_entry::Column::MountId.eq(mount))
        .and_where(vfs_entry::Column::GenerationSequence.eq(sequence))
        .and_where(vfs_entry::Column::Kind.eq(2))
        .and_where(vfs_entry::Column::FileId.is_in(ids.iter().copied()))
        .group_by_col(vfs_entry::Column::FileId)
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
    Ok(())
}

// Walk the discarded part of the previous tree once. Never rewrite a shared
// backing row. Untouched overrides carry forward, even across multiple slabs.
async fn reconcile_shared_links(
    tx: &DatabaseTransaction,
    mount: &str,
    previous: (i64, i64),
    compiled: &mut CompileResult,
    groups: &mut BTreeMap<i64, i64>,
    metrics: &mut BuildMetrics,
) -> CatalogResult<BTreeMap<i64, i64>> {
    let mut overrides: BTreeMap<_, _> = vfs_link_override::Entity::find()
        .select_only()
        .columns([
            vfs_link_override::Column::FileId,
            vfs_link_override::Column::LinkCount,
        ])
        .filter(vfs_link_override::Column::MountId.eq(mount))
        .filter(vfs_link_override::Column::GenSeq.eq(previous.0))
        .into_tuple::<(i64, i64)>()
        .all(tx)
        .await?
        .into_iter()
        .collect();
    const PAGE_ROWS: u64 = 1024;
    let mut stack = vec![(previous, -1i64)];
    while let Some(((generation, parent), after)) = stack.pop() {
        if compiled.shared_targets.contains(&(generation, parent)) {
            continue;
        }
        let rows: Vec<(i32, i64, i64, i64, i64, i64, i64)> = vfs_entry::Entity::find()
            .select_only()
            .columns([
                vfs_entry::Column::Kind,
                vfs_entry::Column::FileId,
                vfs_entry::Column::LinkCount,
                vfs_entry::Column::ChildrenGen,
                vfs_entry::Column::ChildrenParentInode,
                vfs_entry::Column::SubtreeNodes,
                vfs_entry::Column::SortOrder,
            ])
            .filter(vfs_entry::Column::MountId.eq(mount))
            .filter(vfs_entry::Column::GenerationSequence.eq(generation))
            .filter(vfs_entry::Column::ParentInode.eq(parent))
            .filter(vfs_entry::Column::SortOrder.gt(after))
            .order_by_asc(vfs_entry::Column::SortOrder)
            .order_by_asc(vfs_entry::Column::ChildInode)
            .limit(PAGE_ROWS)
            .into_tuple()
            .all(tx)
            .await?;
        metrics.prior_pages += 1;
        metrics.prior_rows += rows.len() as u64;
        if rows.len() == PAGE_ROWS as usize
            && let Some(last) = rows.last()
        {
            stack.push(((generation, parent), last.6));
        }
        for (kind, file_id, stored, children_gen, children_parent, nodes, _) in rows {
            if kind == 1 && nodes > 0 {
                stack.push(((children_gen, children_parent), -1));
            } else if kind == 2 {
                if let Some(prior) = compiled.prior_links.get_mut(&file_id) {
                    if prior.remaining <= 0 {
                        return Err(CatalogError::Schema);
                    }
                    prior.remaining -= 1;
                } else {
                    // No new occurrence. Decrement the effective count, which may
                    // already differ from the value stored in this older slice.
                    let links = overrides.get(&file_id).copied().unwrap_or(stored);
                    if links <= 0 {
                        return Err(CatalogError::Schema);
                    }
                    if links == 1 {
                        overrides.remove(&file_id);
                    } else {
                        overrides.insert(file_id, links - 1);
                    }
                }
            }
        }
    }
    for (&file_id, prior) in &compiled.prior_links {
        overrides.remove(&file_id);
        if prior.remaining == 0 {
            continue;
        }
        if prior.changed {
            return Err(CatalogError::Conflict);
        }
        let links = groups.entry(file_id).or_insert(1);
        *links = links
            .checked_add(prior.remaining)
            .ok_or(CatalogError::Capacity)?;
        if prior.uniform_stored != Some(*links) {
            overrides.insert(file_id, *links);
        }
    }
    Ok(overrides)
}

pub(super) async fn finalize_links(
    tx: &DatabaseTransaction,
    mount: &str,
    sequence: i64,
    reuse: Option<(i64, i64)>,
    compiled: &mut CompileResult,
    metrics: &mut BuildMetrics,
) -> CatalogResult<()> {
    // Only repeated file IDs leave the grouping query. Check their versions
    // and update by (mount, generation, file_id) using bounded index seeks.
    let mut groups: BTreeMap<i64, i64> = vfs_entry::Entity::find()
        .select_only()
        .column(vfs_entry::Column::FileId)
        .column_as(Expr::col(Asterisk).count(), "links")
        .filter(vfs_entry::Column::MountId.eq(mount))
        .filter(vfs_entry::Column::GenerationSequence.eq(sequence))
        .filter(vfs_entry::Column::Kind.eq(2))
        .group_by(vfs_entry::Column::FileId)
        .having(Expr::col(Asterisk).count().gt(1))
        .into_tuple::<(i64, i64)>()
        .all(tx)
        .await?
        .into_iter()
        .collect();
    metrics.own_duplicate_groups = groups.len();
    let ids: Vec<_> = groups.keys().copied().collect();
    for chunk in ids.chunks(400) {
        check_own_link_conflicts(tx, mount, sequence, chunk).await?;
    }
    let overrides = if compiled.shared_targets.is_empty() {
        BTreeMap::new()
    } else {
        reconcile_shared_links(
            tx,
            mount,
            reuse.ok_or(CatalogError::Schema)?,
            compiled,
            &mut groups,
            metrics,
        )
        .await?
    };
    metrics.duplicate_groups = groups.len();
    metrics.link_overrides = overrides.len();
    let mut by_count = BTreeMap::<i64, Vec<i64>>::new();
    for (file_id, links) in groups {
        by_count.entry(links).or_default().push(file_id);
    }
    for (links, ids) in by_count {
        for chunk in ids.chunks(400) {
            let result = vfs_entry::Entity::update_many()
                .col_expr(vfs_entry::Column::LinkCount, Expr::val(links))
                .filter(vfs_entry::Column::MountId.eq(mount))
                .filter(vfs_entry::Column::GenerationSequence.eq(sequence))
                .filter(vfs_entry::Column::Kind.eq(2))
                .filter(vfs_entry::Column::FileId.is_in(chunk.iter().copied()))
                .exec(tx)
                .await?;
            metrics.link_rows += result.rows_affected;
        }
    }
    let overrides: Vec<_> = overrides.into_iter().collect();
    for chunk in overrides.chunks(200) {
        vfs_link_override::Entity::insert_many(chunk.iter().map(|&(file_id, link_count)| {
            vfs_link_override::Model {
                mount_id: mount.to_owned(),
                gen_seq: sequence,
                file_id,
                link_count,
            }
            .into_active_model()
        }))
        .exec_without_returning(tx)
        .await?;
    }
    Ok(())
}
