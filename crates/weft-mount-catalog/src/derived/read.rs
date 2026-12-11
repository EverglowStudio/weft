//! Indexed reads of a sealed generation. Only its root is an ordinary catalog entry.
pub(crate) mod probe;

use super::*;
use crate::{
    AttributeSnapshot, DirectoryPage, Entry, EntryKind, FileId, MAX_PAGE, entities::native_mount,
};
use sea_orm::FromQueryResult;
use std::collections::{BTreeMap, BTreeSet};
use weft_storage::items::ItemFile;

#[derive(Clone, FromQueryResult)]
pub(crate) struct Header {
    #[sea_orm(nested)]
    pub(super) state: GenerationState,
    pub(super) generation_id: String,
    boundary_id: String,
}

#[derive(Clone, FromQueryResult)]
pub(crate) struct GenerationState {
    pub(super) gen_seq: i64,
    pub(super) gen_ordinal: i64,
    pub(super) root_inode: i64,
    pub(super) public_inode: Option<i64>,
    phase: String,
}

impl From<&derived::Model> for GenerationState {
    fn from(row: &derived::Model) -> Self {
        Self {
            gen_seq: row.gen_seq,
            gen_ordinal: row.gen_ordinal,
            root_inode: row.root_inode,
            public_inode: row.public_inode,
            phase: row.phase.clone(),
        }
    }
}

fn headers() -> sea_orm::Select<derived::Entity> {
    use derived::Column as C;
    derived::Entity::find().select_only().columns([
        C::GenSeq,
        C::GenOrdinal,
        C::RootInode,
        C::PublicInode,
        C::GenerationId,
        C::Phase,
        C::BoundaryId,
    ])
}

impl GenerationState {
    fn readable(&self) -> CatalogResult<()> {
        if matches!(self.phase.as_str(), "ready" | "current" | "retiring") {
            Ok(())
        } else {
            Err(CatalogError::StaleDirectory)
        }
    }

    pub(crate) fn held_activation(&self) -> CatalogResult<Option<String>> {
        self.readable()?;
        Ok(self.public_inode.map(|id| id.to_string()))
    }
}

impl Header {
    pub(crate) fn held_activation(&self) -> CatalogResult<Option<String>> {
        self.state.held_activation()
    }

    pub(crate) async fn activation(
        &self,
        tx: &DatabaseTransaction,
        mount: &str,
        lease: Option<&str>,
    ) -> CatalogResult<String> {
        self.state.readable()?;
        let activation = self
            .state
            .public_inode
            .ok_or(CatalogError::StaleDirectory)?
            .to_string();
        if let Some(lease) = lease {
            if lease != activation {
                return Err(CatalogError::StaleDirectory);
            }
        } else {
            if self.state.phase != "current" {
                return Err(CatalogError::StaleDirectory);
            }
            let in_flight = generation_publication::Entity::find()
                .filter(generation_publication::Column::MountId.eq(mount))
                .filter(generation_publication::Column::BoundaryId.eq(&self.boundary_id))
                .filter(generation_publication::Column::Phase.is_in(["issued", "installed"]))
                .select_only()
                .column(generation_publication::Column::OperationId)
                .into_tuple::<String>()
                .one(tx)
                .await?;
            if in_flight.is_some() {
                return Err(CatalogError::StaleDirectory);
            }
        }
        Ok(activation)
    }
}

pub(crate) async fn header(
    db: &impl ConnectionTrait,
    mount: &str,
    sequence: i64,
) -> CatalogResult<Header> {
    headers()
        .filter(derived::Column::MountId.eq(mount))
        .filter(derived::Column::GenSeq.eq(sequence))
        .into_model()
        .one(db)
        .await?
        .ok_or(CatalogError::StaleDirectory)
}

pub(crate) async fn header_by_ordinal(
    db: &impl ConnectionTrait,
    mount: &str,
    ordinal: i64,
) -> CatalogResult<Header> {
    headers()
        .filter(derived::Column::MountId.eq(mount))
        .filter(derived::Column::GenOrdinal.eq(ordinal))
        .into_model()
        .one(db)
        .await?
        .ok_or(CatalogError::StaleDirectory)
}

pub(crate) async fn public_header(
    db: &impl ConnectionTrait,
    mount: &str,
    id: OccurrenceId,
) -> CatalogResult<Option<Header>> {
    if shared::decode_shared_occurrence(id).is_some() {
        return Ok(None);
    }
    Ok(headers()
        .filter(derived::Column::MountId.eq(mount))
        .filter(derived::Column::PublicInode.eq(sql::number(id.0)?))
        .into_model()
        .one(db)
        .await?)
}

/// Seal the public directory's native metadata in the callback transaction
/// which installs, parks or unlinks that exact occurrence. Readers then need
/// only this header, even when Finder asks for a page of public view roots.
pub(crate) async fn project_public_anchor(
    tx: &DatabaseTransaction,
    mount: &str,
    id: OccurrenceId,
) -> CatalogResult<()> {
    let Some(header) = public_header(tx, mount, id).await? else {
        return Ok(());
    };
    if native_mount::Entity::find_by_id(mount.to_owned())
        .one(tx)
        .await?
        .is_none()
    {
        return Ok(());
    }
    let row = sql::entry(tx, mount, id).await?;
    let snapshot = crate::incarnation::snapshot_from_row(
        tx,
        mount,
        id,
        row.native_incarnation as u64,
        Some(&row),
    )
    .await?;
    derived::Entity::update_many()
        .col_expr(
            derived::Column::PublicSnapshot,
            Expr::val(sql::encode(&snapshot)?),
        )
        .filter(derived::Column::MountId.eq(mount))
        .filter(derived::Column::GenSeq.eq(header.state.gen_seq))
        .exec(tx)
        .await?;
    Ok(())
}

pub(crate) async fn public_snapshots(
    tx: &DatabaseTransaction,
    mount: &str,
    ids: &[i64],
) -> CatalogResult<BTreeMap<OccurrenceId, AttributeSnapshot>> {
    if ids.is_empty() {
        return Ok(BTreeMap::new());
    }
    let rows = derived::Entity::find()
        .select_only()
        .columns([
            derived::Column::PublicInode,
            derived::Column::PublicSnapshot,
        ])
        .filter(derived::Column::MountId.eq(mount))
        .filter(derived::Column::PublicInode.is_in(ids.iter().copied()))
        .filter(derived::Column::PublicSnapshot.is_not_null())
        .into_tuple::<(i64, String)>()
        .all(tx)
        .await?;
    rows.into_iter()
        .map(|(id, encoded)| {
            let snapshot: AttributeSnapshot = sql::decode(&encoded)?;
            let id = OccurrenceId(id as u64);
            if snapshot.entry.occurrence_id != id || snapshot.entry.kind != EntryKind::Directory {
                return Err(CatalogError::Schema);
            }
            Ok((id, snapshot))
        })
        .collect()
}

pub(crate) fn exact_anchor(
    snapshot: &AttributeSnapshot,
    native: u64,
) -> CatalogResult<AttributeSnapshot> {
    if native < 2 {
        return Err(CatalogError::Invalid);
    }
    if snapshot.entry.native_incarnation != native {
        return Err(CatalogError::NotFound);
    }
    Ok(snapshot.clone())
}

/// Resolve a direct or generation-scoped shared VFS row along with its viewing header.
pub(crate) async fn resolve_inode(
    db: &impl ConnectionTrait,
    mount: &str,
    id: OccurrenceId,
) -> CatalogResult<Option<(StoredRow, Header)>> {
    if let Some((ordinal, physical)) = shared::decode_shared_occurrence(id) {
        let Some(row) = vfs_entry::Entity::find_by_id((mount.to_owned(), physical))
            .into_model::<StoredRow>()
            .one(db)
            .await?
        else {
            return Ok(None);
        };
        let header = match header_by_ordinal(db, mount, ordinal).await {
            Ok(header) => header,
            Err(CatalogError::StaleDirectory) => return Ok(None),
            Err(error) => return Err(error),
        };
        if row.generation_sequence >= header.state.gen_seq
            || !shared::is_reachable_in(
                db,
                mount,
                header.state.gen_seq,
                header.state.root_inode,
                row.generation_sequence,
                row.native.entry.parent_inode,
            )
            .await?
        {
            return Ok(None);
        }
        return Ok(Some((row, header)));
    }
    let Some(row) = vfs_entry::Entity::find_by_id((mount.to_owned(), sql::number(id.0)?))
        .into_model::<StoredRow>()
        .one(db)
        .await?
    else {
        return Ok(None);
    };
    let header = match header(db, mount, row.generation_sequence).await {
        Ok(header) => header,
        Err(CatalogError::StaleDirectory) => return Ok(None),
        Err(error) => return Err(error),
    };
    Ok(Some((row, header)))
}

/// Fields used to validate and return a namespace entry. Page queries also
/// retrieve the cursor position and, for native pages, the two attribute fields.
#[derive(Clone, FromQueryResult, serde::Deserialize)]
pub(crate) struct EntryRow {
    pub(crate) child_inode: i64,
    pub(crate) parent_inode: i64,
    pub(crate) file_id: i64,
    pub(crate) native_incarnation: i64,
    pub(crate) kind: i32,
    pub(super) name: String,
    pub(super) entry_id: String,
    pub(super) canonical_item_id: String,
    pub(super) cas_hash: Option<String>,
    pub(super) size: Option<i64>,
    pub(super) media_type: Option<String>,
    pub(crate) revision: i64,
    pub(crate) link_count: i64,
}

#[derive(Clone, FromQueryResult, serde::Deserialize)]
pub(crate) struct NativeRow {
    #[sea_orm(nested)]
    pub(crate) entry: EntryRow,
    pub(crate) parent_file_id: i64,
    pub(crate) mtime_ns: i64,
}

#[derive(FromQueryResult)]
pub(crate) struct StoredRow {
    #[sea_orm(nested)]
    pub(crate) native: NativeRow,
    #[sea_orm(from_alias = "gen")]
    pub(crate) generation_sequence: i64,
    pub(super) product_key: Vec<u8>,
    sort_order: i64,
    pub(crate) children_gen: i64,
    pub(crate) children_parent_inode: i64,
}

pub(crate) fn snapshot(row: EntryRow) -> CatalogResult<Entry> {
    let (kind, file) = match (row.kind, row.cas_hash, row.size, row.media_type) {
        (1, None, None, None) => (EntryKind::Directory, None),
        (2, Some(hash), Some(size), Some(media_type)) if size >= 0 => (
            EntryKind::File,
            Some(ItemFile {
                hash,
                size: size as u64,
                media_type,
            }),
        ),
        _ => return Err(CatalogError::Schema),
    };
    if row.child_inode < 3
        || row.parent_inode < 2
        || row.file_id < 2
        || row.native_incarnation < 2
        || row.revision < 0
        || row.link_count < 1
    {
        return Err(CatalogError::Schema);
    }
    Ok(Entry {
        occurrence_id: OccurrenceId(row.child_inode as u64),
        file_id: FileId(row.file_id as u64),
        native_incarnation: row.native_incarnation as u64,
        parent: OccurrenceId(row.parent_inode as u64),
        entry_id: Some(row.entry_id),
        canonical_item_id: row.canonical_item_id,
        name: row.name,
        kind,
        file,
        link_target: None,
        revision: row.revision as u64,
        content_revision: (kind == EntryKind::File).then_some(row.revision as u64),
        present: true,
    })
}

pub(crate) async fn get(
    tx: &DatabaseTransaction,
    mount: &str,
    id: OccurrenceId,
) -> CatalogResult<Entry> {
    if let Some(entry) = probe::get(tx, mount, id).await? {
        return Ok(entry);
    }
    let row = sql::entry(tx, mount, id).await?;
    if row.reserved {
        return Err(CatalogError::NotFound);
    }
    sql::snapshot(&row)
}

pub(crate) enum Directory {
    Current(OccurrenceId),
    Materialized {
        generation_id: String,
        sequence: i64,
        ordinal: i64,
        children_gen: i64,
        children_parent: i64,
        public_inode: i64,
    },
}

#[derive(Clone, Copy)]
pub(crate) enum DirectoryAccess<'a> {
    Lease(Option<&'a str>),
    Native { held: bool },
}

pub(crate) async fn directory(
    tx: &DatabaseTransaction,
    mount: &str,
    id: OccurrenceId,
    lease: Option<&str>,
) -> CatalogResult<Directory> {
    directory_with_access(tx, mount, id, DirectoryAccess::Lease(lease)).await
}

pub(crate) async fn directory_with_access(
    tx: &DatabaseTransaction,
    mount: &str,
    id: OccurrenceId,
    access: DirectoryAccess<'_>,
) -> CatalogResult<Directory> {
    let activation;
    let (children_gen, children_parent, header) = if let Some((row, header)) =
        resolve_inode(tx, mount, id).await?
    {
        if row.native.entry.kind != 1 {
            return Err(CatalogError::NotDirectory);
        }
        (row.children_gen, row.children_parent_inode, header)
    } else if let Some(header) = public_header(tx, mount, id).await? {
        (header.state.gen_seq, header.state.root_inode, header)
    } else {
        let row = sql::entry(tx, mount, id).await?;
        let lease = match access {
            DirectoryAccess::Lease(lease) => lease,
            DirectoryAccess::Native { held } => {
                activation = match crate::generation::row_generation(tx, mount, &row).await {
                    Err(CatalogError::StaleDirectory) if held => {
                        crate::generation::installed_activation(tx, mount, &row)
                            .await?
                            .ok_or(CatalogError::StaleDirectory)?
                    }
                    result => result?,
                };
                Some(activation.as_str())
            }
        };
        let contents = crate::generation::contents(tx, mount, &row, lease).await?;
        // An explicit GenerationRootRef names the private root. Frozen trees
        // and native staging directories continue to use their own contents.
        if row.kind != "directory" || row.generation_id.as_deref() != Some(&row.canonical_item_id) {
            return Ok(Directory::Current(contents));
        }
        let Some(header) = headers()
            .filter(derived::Column::MountId.eq(mount))
            .filter(derived::Column::GenSeq.eq(row.occurrence_id))
            .into_model::<Header>()
            .one(tx)
            .await?
        else {
            return Ok(Directory::Current(contents));
        };
        header.activation(tx, mount, lease).await?;
        return materialized(header.state.gen_seq, header.state.root_inode, header);
    };
    match access {
        DirectoryAccess::Lease(lease) => {
            header.activation(tx, mount, lease).await?;
        }
        DirectoryAccess::Native { held } => match header.activation(tx, mount, None).await {
            Err(CatalogError::StaleDirectory) if held => {
                header
                    .held_activation()?
                    .ok_or(CatalogError::StaleDirectory)?;
            }
            result => {
                result?;
            }
        },
    }
    materialized(children_gen, children_parent, header)
}

fn materialized(
    children_gen: i64,
    children_parent: i64,
    header: Header,
) -> CatalogResult<Directory> {
    Ok(Directory::Materialized {
        generation_id: header.generation_id,
        sequence: header.state.gen_seq,
        ordinal: header.state.gen_ordinal,
        children_gen,
        children_parent,
        public_inode: header.state.public_inode.ok_or(CatalogError::Schema)?,
    })
}

pub(crate) fn scoped_children(
    mount: &str,
    sequence: i64,
    parent: i64,
) -> sea_orm::Select<vfs_entry::Entity> {
    vfs_entry::Entity::find()
        .filter(vfs_entry::Column::MountId.eq(mount))
        .filter(vfs_entry::Column::GenerationSequence.eq(sequence))
        .filter(vfs_entry::Column::ParentInode.eq(parent))
}

pub(crate) async fn named_child(
    tx: &DatabaseTransaction,
    mount: &str,
    children_gen: i64,
    children_parent: i64,
    name: &str,
) -> CatalogResult<StoredRow> {
    let name = names::component(name)?;
    if names::reserved(&name) {
        return Err(CatalogError::NotFound);
    }
    scoped_children(mount, children_gen, children_parent)
        .filter(vfs_entry::Column::Name.eq(name))
        .into_model()
        .one(tx)
        .await?
        .ok_or(CatalogError::NotFound)
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn lookup(
    tx: &DatabaseTransaction,
    mount: &str,
    parent: OccurrenceId,
    name: &str,
    sequence: i64,
    ordinal: i64,
    children_gen: i64,
    children_parent: i64,
    public_inode: i64,
) -> CatalogResult<Entry> {
    if name == "." || name == ".." {
        let mut current = get(tx, mount, parent).await?;
        if current.parent.0 as i64 == sequence {
            current.parent = OccurrenceId(public_inode as u64);
        }
        return if name == "." {
            Ok(current)
        } else {
            get(tx, mount, current.parent).await
        };
    }
    let row = named_child(tx, mount, children_gen, children_parent, name).await?;
    let mut entry = snapshot(row.native.entry)?;
    let physical_inode = entry.occurrence_id.0 as i64;
    shared::expose_entry(
        &mut entry,
        sequence,
        ordinal,
        row.generation_sequence,
        physical_inode,
    )?;
    entry.parent = parent;
    Ok(entry)
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn page(
    tx: &DatabaseTransaction,
    mount: &str,
    parent: OccurrenceId,
    sequence: i64,
    ordinal: i64,
    children_gen: i64,
    children_parent: i64,
    after: &str,
    limit: u32,
) -> CatalogResult<DirectoryPage> {
    let (rows, through, has_more) = page_rows(
        tx,
        mount,
        parent,
        sequence,
        children_gen,
        children_parent,
        after,
        limit,
    )
    .await?;
    let mut entries = Vec::with_capacity(rows.len());
    for row in rows {
        let mut entry = snapshot(row.native.entry)?;
        let physical_inode = entry.occurrence_id.0 as i64;
        shared::expose_entry(
            &mut entry,
            sequence,
            ordinal,
            row.generation_sequence,
            physical_inode,
        )?;
        entry.parent = parent;
        entries.push(entry);
    }
    Ok(DirectoryPage {
        entries,
        through,
        has_more,
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn page_rows(
    tx: &DatabaseTransaction,
    mount: &str,
    parent: OccurrenceId,
    sequence: i64,
    children_gen: i64,
    children_parent: i64,
    after: &str,
    limit: u32,
) -> CatalogResult<(Vec<StoredRow>, String, bool)> {
    if !(1..=MAX_PAGE).contains(&limit) {
        return Err(CatalogError::Invalid);
    }
    let mut position = -1;
    if !after.is_empty() {
        let (saved_mount, saved_generation, saved_parent, saved_position): (
            String,
            i64,
            OccurrenceId,
            i64,
        ) = sql::decode(after).map_err(|_| CatalogError::Invalid)?;
        if saved_mount != mount || saved_position < 0 {
            return Err(CatalogError::Invalid);
        }
        if saved_generation != sequence {
            return Err(CatalogError::StaleDirectory);
        }
        if saved_parent != parent {
            return Err(CatalogError::Invalid);
        }
        position = saved_position;
    }
    let mut rows = scoped_children(mount, children_gen, children_parent)
        .filter(vfs_entry::Column::SortOrder.gt(position))
        .order_by_asc(vfs_entry::Column::SortOrder)
        .order_by_asc(vfs_entry::Column::ChildInode)
        .limit(u64::from(limit) + 1)
        .into_model::<StoredRow>()
        .all(tx)
        .await?;
    let has_more = rows.len() > limit as usize;
    rows.truncate(limit as usize);
    let through = match rows.last() {
        Some(row) => sql::encode(&(mount, sequence, parent, row.sort_order))?,
        None => after.into(),
    };
    Ok((rows, through, has_more))
}

pub(crate) fn attributes(
    row: NativeRow,
    header: &GenerationState,
    owner: &native_mount::Model,
    native: u64,
) -> CatalogResult<AttributeSnapshot> {
    if native < 2 {
        return Err(CatalogError::Invalid);
    }
    if row.entry.native_incarnation != sql::number(native)? {
        return Err(CatalogError::NotFound);
    }
    header.readable()?;
    let links = row.entry.link_count as u64;
    let revision = row.entry.revision as u64;
    let public_parent = header
        .public_inode
        .filter(|_| row.entry.parent_inode == header.root_inode);
    let mut entry = snapshot(row.entry)?;
    if let Some(id) = public_parent {
        entry.parent = OccurrenceId(id as u64);
    }
    let parent = FileId(public_parent.unwrap_or(row.parent_file_id) as u64);
    let attrs = crate::native::initial(owner, &entry, row.mtime_ns);
    Ok(crate::native::assemble(
        entry, parent, owner, attrs, links, revision,
    ))
}

pub(crate) async fn native_child_attributes(
    tx: &DatabaseTransaction,
    mount: &str,
    sequence: i64,
    parent: OccurrenceId,
    mut row: StoredRow,
    native: u64,
) -> CatalogResult<AttributeSnapshot> {
    let header = header(tx, mount, sequence).await?;
    let owner = crate::native::config(tx, mount).await?;
    if row.generation_sequence != sequence
        && row.native.entry.kind == 2
        && let Some(override_links) =
            shared::link_override_one(tx, mount, sequence, row.native.entry.file_id).await?
    {
        row.native.entry.link_count = override_links;
    }
    let physical_inode = row.native.entry.child_inode;
    let row_gen = row.generation_sequence;
    let mut value = attributes(row.native, &header.state, &owner, native)?;
    shared::expose_entry(
        &mut value.entry,
        sequence,
        header.state.gen_ordinal,
        row_gen,
        physical_inode,
    )?;
    value.entry.parent = parent;
    Ok(value)
}

pub(crate) struct ResolvedPageRow {
    row: StoredRow,
    header: Header,
    occurrence: OccurrenceId,
    parent_override: Option<OccurrenceId>,
}

pub(crate) async fn native_page(
    tx: &DatabaseTransaction,
    mount: &str,
    requested: &[(OccurrenceId, u64)],
) -> CatalogResult<BTreeMap<OccurrenceId, ResolvedPageRow>> {
    let mut raw_physical = Vec::new();
    let mut shared_requests = Vec::new();
    let mut all_physical = BTreeSet::new();
    for &(id, _) in requested {
        if let Some((ordinal, physical)) = shared::decode_shared_occurrence(id) {
            shared_requests.push((id, ordinal, physical));
            all_physical.insert(physical);
        } else if let Ok(physical) = i64::try_from(id.0) {
            raw_physical.push((id, physical));
            all_physical.insert(physical);
        }
    }
    if all_physical.is_empty() {
        return Ok(BTreeMap::new());
    }
    let rows: BTreeMap<i64, StoredRow> = vfs_entry::Entity::find()
        .filter(vfs_entry::Column::MountId.eq(mount))
        .filter(vfs_entry::Column::ChildInode.is_in(all_physical))
        .into_model::<StoredRow>()
        .all(tx)
        .await?
        .into_iter()
        .map(|row| (row.native.entry.child_inode, row))
        .collect();
    if rows.is_empty() {
        return Ok(BTreeMap::new());
    }
    let mut gen_seqs = BTreeSet::new();
    for &(_, physical) in &raw_physical {
        if let Some(row) = rows.get(&physical) {
            gen_seqs.insert(row.generation_sequence);
        }
    }
    let headers_by_seq: BTreeMap<i64, Header> = if gen_seqs.is_empty() {
        BTreeMap::new()
    } else {
        headers()
            .filter(derived::Column::MountId.eq(mount))
            .filter(derived::Column::GenSeq.is_in(gen_seqs))
            .into_model::<Header>()
            .all(tx)
            .await?
            .into_iter()
            .map(|h| (h.state.gen_seq, h))
            .collect()
    };
    let ordinals: BTreeSet<i64> = shared_requests.iter().map(|&(_, ord, _)| ord).collect();
    let headers_by_ord: BTreeMap<i64, Header> = if ordinals.is_empty() {
        BTreeMap::new()
    } else {
        headers()
            .filter(derived::Column::MountId.eq(mount))
            .filter(derived::Column::GenOrdinal.is_in(ordinals))
            .into_model::<Header>()
            .all(tx)
            .await?
            .into_iter()
            .map(|h| (h.state.gen_ordinal, h))
            .collect()
    };

    let mut result = BTreeMap::new();
    for (id, physical) in raw_physical {
        let Some(row) = rows.get(&physical) else {
            continue;
        };
        let Some(header) = headers_by_seq.get(&row.generation_sequence) else {
            continue;
        };
        result.insert(
            id,
            ResolvedPageRow {
                row: StoredRow {
                    native: row.native.clone(),
                    generation_sequence: row.generation_sequence,
                    product_key: row.product_key.clone(),
                    sort_order: row.sort_order,
                    children_gen: row.children_gen,
                    children_parent_inode: row.children_parent_inode,
                },
                header: header.clone(),
                occurrence: id,
                parent_override: None,
            },
        );
    }

    if !shared_requests.is_empty() {
        let mut by_view_gen: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
        for &(_, ordinal, physical) in &shared_requests {
            if let (Some(row), Some(header)) = (rows.get(&physical), headers_by_ord.get(&ordinal))
                && row.generation_sequence < header.state.gen_seq
                && row.native.entry.kind == 2
            {
                by_view_gen
                    .entry(header.state.gen_seq)
                    .or_default()
                    .push(row.native.entry.file_id);
            }
        }
        let mut overrides_by_gen: BTreeMap<i64, BTreeMap<i64, i64>> = BTreeMap::new();
        for (view_gen, file_ids) in by_view_gen {
            let map = shared::link_overrides(tx, mount, view_gen, &file_ids).await?;
            if !map.is_empty() {
                overrides_by_gen.insert(view_gen, map);
            }
        }
        let mut reach_cache: BTreeMap<(i64, i64, i64), bool> = BTreeMap::new();
        let mut parent_cache: BTreeMap<(i64, i64, i64), OccurrenceId> = BTreeMap::new();
        for (id, ordinal, physical) in shared_requests {
            let Some(row) = rows.get(&physical) else {
                continue;
            };
            let Some(header) = headers_by_ord.get(&ordinal) else {
                continue;
            };
            if row.generation_sequence >= header.state.gen_seq {
                continue;
            }
            let rkey = (
                header.state.gen_seq,
                row.generation_sequence,
                row.native.entry.parent_inode,
            );
            let reachable = match reach_cache.get(&rkey) {
                Some(&ok) => ok,
                None => {
                    let ok = shared::is_reachable_in(
                        tx,
                        mount,
                        header.state.gen_seq,
                        header.state.root_inode,
                        row.generation_sequence,
                        row.native.entry.parent_inode,
                    )
                    .await?;
                    reach_cache.insert(rkey, ok);
                    ok
                }
            };
            if !reachable {
                continue;
            }
            let parent = match parent_cache.get(&rkey) {
                Some(&p) => p,
                None => {
                    let p = shared::resolve_parent_occurrence(
                        tx,
                        mount,
                        shared::ViewContext {
                            gen_seq: header.state.gen_seq,
                            gen_ordinal: header.state.gen_ordinal,
                            root_inode: header.state.root_inode,
                            public_inode: header.state.public_inode,
                        },
                        row.generation_sequence,
                        row.native.entry.parent_inode,
                    )
                    .await?;
                    parent_cache.insert(rkey, p);
                    p
                }
            };
            let mut native = row.native.clone();
            if native.entry.kind == 2
                && let Some(&links) = overrides_by_gen
                    .get(&header.state.gen_seq)
                    .and_then(|map| map.get(&native.entry.file_id))
            {
                native.entry.link_count = links;
            }
            result.insert(
                id,
                ResolvedPageRow {
                    row: StoredRow {
                        native,
                        generation_sequence: row.generation_sequence,
                        product_key: row.product_key.clone(),
                        sort_order: row.sort_order,
                        children_gen: row.children_gen,
                        children_parent_inode: row.children_parent_inode,
                    },
                    header: header.clone(),
                    occurrence: id,
                    parent_override: Some(parent),
                },
            );
        }
    }
    Ok(result)
}

pub(crate) async fn native_attributes(
    tx: &DatabaseTransaction,
    mount: &str,
    occurrence: OccurrenceId,
    mut row: StoredRow,
    header: Header,
    native: u64,
) -> CatalogResult<AttributeSnapshot> {
    let owner = crate::native::config(tx, mount).await?;
    let is_shared = shared::decode_shared_occurrence(occurrence).is_some();
    if is_shared && row.native.entry.kind == 1 {
        row.native.entry.native_incarnation = sql::number(occurrence.0)?;
    }
    if is_shared
        && row.native.entry.kind == 2
        && let Some(links) =
            shared::link_override_one(tx, mount, header.state.gen_seq, row.native.entry.file_id)
                .await?
    {
        row.native.entry.link_count = links;
    }
    let raw_parent = row.native.entry.parent_inode;
    let source_gen = row.generation_sequence;
    let mut value = attributes(row.native, &header.state, &owner, native)?;
    if is_shared {
        value.entry.occurrence_id = occurrence;
        value.entry.parent = shared::resolve_parent_occurrence(
            tx,
            mount,
            shared::ViewContext {
                gen_seq: header.state.gen_seq,
                gen_ordinal: header.state.gen_ordinal,
                root_inode: header.state.root_inode,
                public_inode: header.state.public_inode,
            },
            source_gen,
            raw_parent,
        )
        .await?;
    }
    Ok(value)
}

pub(crate) fn page_attributes(
    resolved: &ResolvedPageRow,
    owner: &native_mount::Model,
    native: u64,
) -> CatalogResult<AttributeSnapshot> {
    let mut native_row = resolved.row.native.clone();
    if shared::decode_shared_occurrence(resolved.occurrence).is_some() && native_row.entry.kind == 1
    {
        native_row.entry.native_incarnation = sql::number(resolved.occurrence.0)?;
    }
    let mut value = attributes(native_row, &resolved.header.state, owner, native)?;
    value.entry.occurrence_id = resolved.occurrence;
    if let Some(parent) = resolved.parent_override {
        value.entry.parent = parent;
    }
    Ok(value)
}
