//! A live public directory keeps its native identity while a complete immutable
//! generation is committed underneath it. Only directory handles follow heads.
use super::*;
use crate::{
    AttributeSnapshot, Entry, EntryKind, FileId, GenerationSwitch, NativeDirectoryPage,
    NativePageRequest, entities::native_mount,
};
use sea_orm::ActiveModelTrait;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

/// Runtime directory aliases cannot collide with persisted occurrences or each other.
pub const FIRST_DIRECTORY_ALIAS: i64 = 1 << 62;
const MAX_DIRECTORY_ALIASES: usize = 1_000_000;

#[derive(Clone)]
struct Directory {
    boundary: String,
    anchor: i64,
    file: Option<i64>,
}

#[derive(Default)]
struct Aliases {
    directories: BTreeMap<(String, i64), Directory>,
    occurrences: BTreeMap<(String, i64, i64), i64>,
    next: i64,
}

#[derive(Clone, Default)]
pub(crate) struct Boundaries(Arc<Mutex<Aliases>>);

impl Boundaries {
    fn get(&self, mount: &str, id: OccurrenceId) -> Option<Directory> {
        let id = i64::try_from(id.0).ok()?;
        self.0
            .lock()
            .expect("live directory aliases")
            .directories
            .get(&(mount.to_owned(), id))
            .cloned()
    }

    fn insert_root(&self, row: &derived::Model) -> CatalogResult<()> {
        let anchor = row.public_inode.ok_or(CatalogError::Schema)?;
        self.0
            .lock()
            .expect("live directory aliases")
            .directories
            .insert(
                (row.mount_id.clone(), anchor),
                Directory {
                    boundary: row.boundary_id.clone(),
                    anchor,
                    file: None,
                },
            );
        Ok(())
    }

    fn occurrence(&self, mount: &str, dir: &Directory, file: i64) -> CatalogResult<OccurrenceId> {
        let mut aliases = self.0.lock().expect("live directory aliases");
        let key = (mount.to_owned(), dir.anchor, file);
        if let Some(alias) = aliases.occurrences.get(&key) {
            return Ok(OccurrenceId(*alias as u64));
        }
        if aliases.occurrences.len() >= MAX_DIRECTORY_ALIASES {
            return Err(CatalogError::Capacity);
        }
        let alias = FIRST_DIRECTORY_ALIAS
            .checked_add(aliases.next)
            .ok_or(CatalogError::Capacity)?;
        aliases.next = aliases.next.checked_add(1).ok_or(CatalogError::Capacity)?;
        aliases.occurrences.insert(key, alias);
        aliases.directories.insert(
            (mount.into(), alias),
            Directory {
                boundary: dir.boundary.clone(),
                anchor: dir.anchor,
                file: Some(file),
            },
        );
        Ok(OccurrenceId(alias as u64))
    }
}

struct Snapshot {
    directory: Directory,
    generation: derived::Model,
    inode: i64,
    row: Option<read::StoredRow>,
}

impl Snapshot {
    async fn load(
        tx: &DatabaseTransaction,
        mount: &str,
        directory: Directory,
        generation: Option<&str>,
    ) -> CatalogResult<Self> {
        let select = derived::Entity::find()
            .filter(derived::Column::MountId.eq(mount))
            .filter(derived::Column::BoundaryId.eq(&directory.boundary));
        let select = match generation {
            Some(id) => select
                .filter(derived::Column::GenerationId.eq(id))
                .filter(derived::Column::Phase.is_in(["current", "retiring"])),
            None => select
                .filter(derived::Column::PublicInode.eq(directory.anchor))
                .filter(derived::Column::Phase.eq("current")),
        };
        let generation = select.one(tx).await?.ok_or(CatalogError::StaleDirectory)?;
        let row = if let Some(file) = directory.file {
            let mut rows = vfs_entry::Entity::find()
                .filter(vfs_entry::Column::MountId.eq(mount))
                .filter(vfs_entry::Column::GenerationSequence.eq(generation.gen_seq))
                .filter(vfs_entry::Column::FileId.eq(file))
                .filter(vfs_entry::Column::Kind.eq(1))
                .limit(2)
                .into_model::<read::StoredRow>()
                .all(tx)
                .await?;
            if rows.len() > 1 {
                return Err(CatalogError::Conflict);
            }
            Some(rows.pop().ok_or(CatalogError::NotFound)?)
        } else {
            None
        };
        let inode = row
            .as_ref()
            .map_or(generation.root_inode, |row| row.native.entry.child_inode);
        Ok(Self {
            directory,
            generation,
            inode,
            row,
        })
    }

    async fn attributes(
        &self,
        tx: &DatabaseTransaction,
        catalog: &CatalogStore,
    ) -> CatalogResult<AttributeSnapshot> {
        let mount = &self.generation.mount_id;
        if let Some(row) = &self.row {
            let owner = crate::native::config(tx, mount).await?;
            self.child(catalog, row.native.clone(), &owner)
        } else {
            let encoded = self
                .generation
                .public_snapshot
                .as_ref()
                .ok_or(CatalogError::Schema)?;
            let value: AttributeSnapshot = sql::decode(encoded)?;
            if value.entry.occurrence_id.0 != self.directory.anchor as u64 {
                return Err(CatalogError::Schema);
            }
            Ok(value)
        }
    }

    fn child(
        &self,
        catalog: &CatalogStore,
        row: read::NativeRow,
        owner: &native_mount::Model,
    ) -> CatalogResult<AttributeSnapshot> {
        let mount = &self.generation.mount_id;
        let file = row.entry.file_id;
        let parent = if row.entry.parent_inode == self.generation.root_inode {
            OccurrenceId(self.directory.anchor as u64)
        } else {
            catalog
                .live_derived
                .occurrence(mount, &self.directory, row.parent_file_id)?
        };
        let native = row.entry.native_incarnation as u64;
        let header = read::GenerationState::from(&self.generation);
        let mut value = read::attributes(row, &header, owner, native)?;
        value.entry.parent = parent;
        if value.entry.kind == EntryKind::Directory {
            let occurrence = catalog
                .live_derived
                .occurrence(mount, &self.directory, file)?;
            value.entry.occurrence_id = occurrence;
            value.entry.native_incarnation = occurrence.0;
        }
        Ok(value)
    }

    async fn parent(
        &self,
        tx: &DatabaseTransaction,
        catalog: &CatalogStore,
    ) -> CatalogResult<AttributeSnapshot> {
        let mount = &self.generation.mount_id;
        match &self.row {
            Some(row) if row.native.entry.parent_inode != self.generation.root_inode => {
                let parent = read::inode(
                    tx,
                    mount,
                    OccurrenceId(row.native.entry.parent_inode as u64),
                )
                .await?
                .ok_or(CatalogError::Schema)?;
                let owner = crate::native::config(tx, mount).await?;
                self.child(catalog, parent.native, &owner)
            }
            Some(_) => sql::decode(
                self.generation
                    .public_snapshot
                    .as_ref()
                    .ok_or(CatalogError::Schema)?,
            ),
            None => {
                let row =
                    sql::entry(tx, mount, OccurrenceId(self.generation.parent as u64)).await?;
                crate::incarnation::snapshot_from_row(
                    tx,
                    mount,
                    OccurrenceId(row.occurrence_id as u64),
                    row.native_incarnation as u64,
                    Some(&row),
                )
                .await
            }
        }
    }
}

impl CatalogStore {
    /// Call before native admission on open, and after a first ordinary publication.
    pub async fn register_live_derived(&self, mount: &str) -> CatalogResult<()> {
        let Some(namespace) = self.derived_namespace.as_ref() else {
            return Ok(());
        };
        let rows = derived::Entity::find()
            .filter(derived::Column::MountId.eq(mount))
            .filter(derived::Column::Phase.eq("current"))
            .all(&self.connection)
            .await?;
        for row in rows {
            if namespace.live_directories(&decode(&row)?.binding.plan) {
                self.live_derived.insert_root(&row)?;
            }
        }
        Ok(())
    }

    pub fn is_live_derived_directory(&self, mount: &str, id: OccurrenceId) -> bool {
        self.live_derived.get(mount, id).is_some()
    }

    pub fn live_derived_roots(&self, mount: &str) -> Vec<u64> {
        self.live_derived
            .0
            .lock()
            .expect("live directory aliases")
            .directories
            .range((mount.into(), 0)..(mount.into(), FIRST_DIRECTORY_ALIAS))
            .map(|((_, id), _)| *id as u64)
            .collect()
    }

    /// A compiled successor and its exact public anchor move together under
    /// the lifecycle fence. SQLite commits both or neither on interruption.
    pub async fn publish_live_derived(&self, request: &GenerationSwitch) -> CatalogResult<()> {
        let mount = &request.next.mount_id;
        let tx = self.begin().await?;
        let result = async {
            let next = load(&tx, mount, &request.next.generation_id).await?;
            let root = generation::Entity::find_by_id((mount.clone(), next.generation_id.clone()))
                .one(&tx)
                .await?
                .ok_or(CatalogError::Conflict)?;
            if next.phase != "ready"
                || next.public_inode.is_some()
                || next.boundary_id != request.next.boundary_id
                || crate::generation::root_ref(&tx, root).await? != request.next
                || generation_publication::Entity::find()
                    .filter(generation_publication::Column::MountId.eq(mount))
                    .filter(generation_publication::Column::BoundaryId.eq(&next.boundary_id))
                    .filter(generation_publication::Column::Phase.ne("settled"))
                    .one(&tx)
                    .await?
                    .is_some()
            {
                return Err(CatalogError::Conflict);
            }
            let anchor = sql::named(&tx, mount, request.next.parent, &request.next.name)
                .await?
                .ok_or(CatalogError::Conflict)?;
            let observed = sql::snapshot(&anchor)?;
            if anchor.kind != crate::generation::DIRECTORY
                || anchor.bound_entry_id.as_ref() != Some(&next.boundary_id)
                || Some(observed.stamp()) != request.expected
                || !self.is_live_derived_directory(mount, observed.occurrence_id)
            {
                return Err(CatalogError::Conflict);
            }
            let previous = load(&tx, mount, &anchor.canonical_item_id).await?;
            if previous.phase != "current"
                || previous.boundary_id != next.boundary_id
                || previous.public_inode != Some(anchor.occurrence_id)
                || previous.root_access_key != next.root_access_key
            {
                return Err(CatalogError::Conflict);
            }
            let parent = sql::entry(&tx, mount, request.next.parent).await?;
            let config = sql::mount(&tx, mount).await?;
            if !graph::lookup(&tx, &config, &parent, &request.next.name)
                .await?
                .is_empty()
            {
                return Err(CatalogError::Conflict);
            }

            let revision = sql::number(sql::revision(&tx).await?)?;
            let mut old = previous.into_active_model();
            old.phase = Set("retiring".into());
            old.public_inode = Set(None);
            old.update(&tx).await?;
            let mut row = next.into_active_model();
            row.phase = Set("current".into());
            row.public_inode = Set(Some(anchor.occurrence_id));
            let generation = row.generation_id.as_ref().clone();
            row.update(&tx).await?;
            let mut anchor = anchor.into_active_model();
            anchor.canonical_item_id = Set(generation.clone());
            anchor.generation_id = Set(Some(generation));
            anchor.revision = Set(revision);
            anchor.update(&tx).await?;

            crate::native::namespace_changed(&tx, mount, &observed, &[observed.occurrence_id])
                .await?;
            read::project_public_anchor(&tx, mount, observed.occurrence_id).await
        }
        .await;
        sql::finish(tx, result).await
    }

    pub(crate) async fn live_attributes(
        &self,
        mount: &str,
        id: OccurrenceId,
        native: Option<u64>,
    ) -> CatalogResult<Option<AttributeSnapshot>> {
        let Some(directory) = self.live_derived.get(mount, id) else {
            return Ok(None);
        };
        let tx = self.attribute_read_snapshot().await?;
        let result = async {
            let observed = Snapshot::load(&tx, mount, directory, None)
                .await?
                .attributes(&tx, self)
                .await?;
            if native.is_some_and(|native| native != observed.entry.native_incarnation) {
                return Err(CatalogError::NotFound);
            }
            Ok(Some(observed))
        }
        .await;
        sql::finish(tx, result).await
    }

    pub(crate) async fn live_lookup_native(
        &self,
        mount: &str,
        parent: OccurrenceId,
        native: u64,
        name: &str,
        admit: &impl Fn(&Entry) -> CatalogResult<bool>,
    ) -> CatalogResult<Option<AttributeSnapshot>> {
        let Some(directory) = self.live_derived.get(mount, parent) else {
            return Ok(None);
        };
        let tx = self.attribute_read_snapshot().await?;
        let result = async {
            let snapshot = Snapshot::load(&tx, mount, directory, None).await?;
            let current = snapshot.attributes(&tx, self).await?;
            let current = read::exact_anchor(&current, native)?;
            admit(&current.entry)?;
            let child = match name {
                "." => current,
                ".." => snapshot.parent(&tx, self).await?,
                _ => {
                    let row = read::named_child(
                        &tx,
                        mount,
                        snapshot.generation.gen_seq,
                        snapshot.inode,
                        name,
                    )
                    .await?;
                    let owner = crate::native::config(&tx, mount).await?;
                    snapshot.child(self, row.native, &owner)?
                }
            };
            Ok(Some(child))
        }
        .await;
        sql::finish(tx, result).await
    }

    pub(crate) async fn begin_live_directory(
        &self,
        mount: &str,
        id: OccurrenceId,
        native: u64,
        admit: impl FnOnce(&Entry) -> CatalogResult<bool>,
    ) -> CatalogResult<(Entry, String, String)> {
        let directory = self
            .live_derived
            .get(mount, id)
            .ok_or(CatalogError::NotFound)?;
        let tx = self.attribute_read_snapshot().await?;
        let result = async {
            let snapshot = Snapshot::load(&tx, mount, directory, None).await?;
            let current = snapshot.attributes(&tx, self).await?;
            let current = read::exact_anchor(&current, native)?;
            admit(&current.entry)?;
            let id = snapshot.generation.generation_id;
            Ok((current.entry, id.clone(), id))
        }
        .await;
        sql::finish(tx, result).await
    }

    /// The lease identifies a generation, while the native directory identifies
    /// a logical location. Dots and children are admitted under the same snapshot.
    pub async fn live_directory_page(
        &self,
        mount: &str,
        request: NativePageRequest<'_>,
        generation: Option<&str>,
        include_dots: bool,
        expected_file: FileId,
    ) -> CatalogResult<(
        NativeDirectoryPage,
        Option<(AttributeSnapshot, AttributeSnapshot)>,
    )> {
        let directory = self
            .live_derived
            .get(mount, request.directory)
            .ok_or(CatalogError::NotFound)?;
        let tx = self.attribute_read_snapshot().await?;
        let result = async {
            let snapshot = Snapshot::load(&tx, mount, directory, generation).await?;
            let current = snapshot.attributes(&tx, self).await?;
            let current = read::exact_anchor(&current, request.native_incarnation)?;
            if current.entry.file_id != expected_file {
                return Err(CatalogError::StaleNative);
            }
            let owner = crate::native::config(&tx, mount).await?;
            let (rows, through, has_more) = read::page_rows(
                &tx,
                mount,
                request.directory,
                snapshot.generation.gen_seq,
                snapshot.inode,
                request.after,
                request.limit,
            )
            .await?;
            let entries = rows
                .into_iter()
                .map(|row| snapshot.child(self, row.native, &owner))
                .collect::<CatalogResult<_>>()?;
            let dots = if include_dots {
                Some((current, snapshot.parent(&tx, self).await?))
            } else {
                None
            };
            Ok((
                NativeDirectoryPage {
                    entries,
                    through,
                    has_more,
                },
                dots,
            ))
        }
        .await;
        sql::finish(tx, result).await
    }
}
