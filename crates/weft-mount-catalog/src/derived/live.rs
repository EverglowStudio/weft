//! A live public directory keeps its native identity while a complete immutable
//! generation is committed underneath it. Only directory handles follow heads.
use super::*;
use crate::{
    AttributeSnapshot, Entry, EntryKind, FileId, GenerationSwitch, NativeDirectoryPage,
    NativePageRequest, entities::native_mount,
};
use sea_orm::{ActiveModelTrait, sea_query::Alias};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

mod unlink;

/// Runtime directory aliases cannot collide with persisted occurrences or each other.
pub const FIRST_DIRECTORY_ALIAS: i64 = 1 << 62;
/// Bits 0..37 identify the physical anchor. Bits 37..62 hold the alias
/// ordinal within that anchor, so native clients can filter a whole root.
pub const DIRECTORY_ALIAS_ROOT_MASK: u64 = shared::SHARED_INODE_MASK;
const MAX_DIRECTORY_ALIASES: usize = 1_000_000;
const _: () = assert!(MAX_DIRECTORY_ALIASES <= 1 << (62 - shared::SHARED_INODE_BITS));

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LiveChangeKind {
    Addition,
    Removal,
}

#[derive(Clone, Debug)]
pub struct LiveChange {
    pub kind: LiveChangeKind,
    pub ancestors: Vec<(String, FileId)>,
    pub member: AttributeSnapshot,
    /// The formerly current immutable input, pinned until that native parent
    /// has acknowledged a change to its public names.
    pub previous_generation: String,
}

#[derive(Clone)]
struct Directory {
    boundary: String,
    anchor: i64,
    anchor_file: FileId,
    file: Option<i64>,
}

struct DeferredDirectory {
    generation: String,
    pending: BTreeSet<String>,
}

#[derive(Default)]
struct Aliases {
    directories: BTreeMap<(String, i64), Directory>,
    active_roots: BTreeMap<(String, String), i64>,
    occurrences: BTreeMap<(String, i64), BTreeMap<i64, i64>>,
    deferred: BTreeMap<(String, OccurrenceId), DeferredDirectory>,
    alias_count: usize,
}

#[derive(Clone, Default)]
pub(crate) struct Boundaries(Arc<Mutex<Aliases>>);

/// Session-scoped pins. A fresh mount reads the durably committed generation.
pub struct DeferredLiveChanges {
    boundaries: Boundaries,
    mount: String,
    parents: Vec<(OccurrenceId, String)>,
}

impl Drop for DeferredLiveChanges {
    fn drop(&mut self) {
        let mut aliases = self.boundaries.0.lock().expect("live directory aliases");
        for (parent, expected) in &self.parents {
            let key = (self.mount.clone(), *parent);
            if aliases
                .deferred
                .get(&key)
                .is_some_and(|directory| &directory.generation == expected)
            {
                aliases.deferred.remove(&key);
            }
        }
    }
}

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
        let encoded = row.public_snapshot.as_ref().ok_or(CatalogError::Schema)?;
        let snapshot: AttributeSnapshot = sql::decode(encoded)?;
        let mut aliases = self.0.lock().expect("live directory aliases");
        aliases
            .active_roots
            .insert((row.mount_id.clone(), row.boundary_id.clone()), anchor);
        aliases.directories.insert(
            (row.mount_id.clone(), anchor),
            Directory {
                boundary: row.boundary_id.clone(),
                anchor,
                anchor_file: snapshot.entry.file_id,
                file: None,
            },
        );
        Ok(())
    }

    pub(super) fn remove_root(&self, mount: &str, boundary: &str) {
        let mut aliases = self.0.lock().expect("live directory aliases");
        if let Some(anchor) = aliases
            .active_roots
            .remove(&(mount.to_owned(), boundary.to_owned()))
        {
            aliases
                .directories
                .retain(|(m, _), dir| !(m == mount && dir.boundary == boundary));
            if let Some(group) = aliases.occurrences.remove(&(mount.to_owned(), anchor)) {
                aliases.alias_count -= group.len();
            }
        }
    }

    fn deferred(&self, mount: &str, parent: OccurrenceId, name: Option<&str>) -> Option<String> {
        self.0
            .lock()
            .expect("live directory aliases")
            .deferred
            .get(&(mount.to_owned(), parent))
            .filter(|directory| name.is_none_or(|name| directory.pending.contains(name)))
            .map(|directory| directory.generation.clone())
    }

    fn occurrence(&self, mount: &str, dir: &Directory, file: i64) -> CatalogResult<OccurrenceId> {
        let mut aliases = self.0.lock().expect("live directory aliases");
        let key = (mount.to_owned(), dir.anchor);
        if let Some(alias) = aliases
            .occurrences
            .get(&key)
            .and_then(|group| group.get(&file))
        {
            return Ok(OccurrenceId(*alias as u64));
        }
        if aliases.alias_count >= MAX_DIRECTORY_ALIASES {
            return Err(CatalogError::Capacity);
        }
        if dir.anchor < 2 || dir.anchor as u64 > DIRECTORY_ALIAS_ROOT_MASK {
            return Err(CatalogError::Schema);
        }
        // Groups are removed only as a whole, when their physical anchor
        // is unpublished. Physical occurrences are never reused.
        let group = aliases.occurrences.entry(key).or_default();
        let alias = FIRST_DIRECTORY_ALIAS
            | ((group.len() as i64) << shared::SHARED_INODE_BITS)
            | dir.anchor;
        group.insert(file, alias);
        aliases.alias_count += 1;
        aliases.directories.insert(
            (mount.into(), alias),
            Directory {
                boundary: dir.boundary.clone(),
                anchor: dir.anchor,
                anchor_file: dir.anchor_file,
                file: Some(file),
            },
        );
        Ok(OccurrenceId(alias as u64))
    }
}

#[test]
fn interleaved_directory_aliases_retain_their_exact_anchor_and_budget() {
    let registry = Boundaries::default();
    let roots = [3, DIRECTORY_ALIAS_ROOT_MASK as i64].map(|anchor| Directory {
        boundary: anchor.to_string(),
        anchor,
        anchor_file: FileId(anchor as u64),
        file: None,
    });
    for root in &roots {
        registry
            .0
            .lock()
            .unwrap()
            .active_roots
            .insert(("mount".to_owned(), root.boundary.clone()), root.anchor);
    }
    let mut previous = None;
    for file in 100..132 {
        for root in &roots {
            let id = registry.occurrence("mount", root, file).unwrap();
            assert!(id.0 >= FIRST_DIRECTORY_ALIAS as u64);
            assert!(previous.is_none_or(|last| id.0 > last));
            previous = Some(id.0);
            assert_eq!(id.0 & DIRECTORY_ALIAS_ROOT_MASK, root.anchor as u64);
            assert_eq!(registry.occurrence("mount", root, file).unwrap(), id);
            assert_eq!(registry.get("mount", id).unwrap().file, Some(file));
        }
    }
    assert_eq!(registry.0.lock().unwrap().alias_count, 64);
    registry.remove_root("mount", &roots[0].boundary);
    assert_eq!(registry.0.lock().unwrap().alias_count, 32);
    assert_eq!(
        registry.occurrence("mount", &roots[1], 131).unwrap().0,
        previous.unwrap()
    );
    registry.remove_root("mount", &roots[1].boundary);
    assert_eq!(registry.0.lock().unwrap().alias_count, 0);
}

fn model_to_native_row(model: &vfs_entry::Model) -> read::NativeRow {
    read::NativeRow {
        entry: read::EntryRow {
            child_inode: model.child_inode,
            parent_inode: model.parent_inode,
            file_id: model.file_id,
            native_incarnation: model.native_incarnation,
            kind: model.kind,
            name: model.name.clone(),
            entry_id: model.entry_id.clone(),
            canonical_item_id: model.canonical_item_id.clone(),
            cas_hash: model.cas_hash.clone(),
            size: model.size,
            media_type: model.media_type.clone(),
            revision: model.revision,
            link_count: model.link_count,
        },
        parent_file_id: model.parent_file_id,
        mtime_ns: model.mtime_ns,
    }
}

struct Snapshot {
    directory: Directory,
    generation: derived::Model,
    children_gen: i64,
    children_parent: i64,
    row: Option<vfs_entry::Model>,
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
            let mut rows = shared::find_reachable_dirs_by_file_id(
                tx,
                mount,
                generation.gen_seq,
                generation.root_inode,
                file,
            )
            .await?;
            if rows.len() > 1 {
                return Err(CatalogError::Conflict);
            }
            Some(rows.pop().ok_or(CatalogError::NotFound)?)
        } else {
            None
        };
        let (children_gen, children_parent) = row
            .as_ref()
            .map_or((generation.gen_seq, generation.root_inode), |row| {
                (row.children_gen, row.children_parent_inode)
            });
        Ok(Self {
            directory,
            generation,
            children_gen,
            children_parent,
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
            self.child(
                catalog,
                row.generation_sequence,
                model_to_native_row(row),
                &owner,
                None,
            )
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
        row_gen: i64,
        mut row: read::NativeRow,
        owner: &native_mount::Model,
        link_override: Option<i64>,
    ) -> CatalogResult<AttributeSnapshot> {
        let mount = &self.generation.mount_id;
        if row.entry.kind == 2
            && let Some(links) = link_override
        {
            row.entry.link_count = links;
        }
        let file = row.entry.file_id;
        let physical_inode = row.entry.child_inode;
        let at_root = row_gen == self.generation.gen_seq
            && row.entry.parent_inode == self.generation.root_inode;
        let parent = if at_root {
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
        if at_root {
            value.parent_file_id = self.directory.anchor_file;
        }
        if value.entry.kind == EntryKind::Directory {
            let occurrence = catalog
                .live_derived
                .occurrence(mount, &self.directory, file)?;
            value.entry.occurrence_id = occurrence;
            value.entry.native_incarnation = occurrence.0;
        } else {
            value.entry.occurrence_id = shared::expose_occurrence(
                self.generation.gen_seq,
                self.generation.gen_ordinal,
                row_gen,
                physical_inode,
            )?;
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
            Some(row)
                if !(row.generation_sequence == self.generation.gen_seq
                    && row.parent_inode == self.generation.root_inode) =>
            {
                let parent = shared::resolve_parent_row(
                    tx,
                    mount,
                    self.generation.gen_seq,
                    row.generation_sequence,
                    row.parent_inode,
                )
                .await?;
                let owner = crate::native::config(tx, mount).await?;
                self.child(
                    catalog,
                    parent.generation_sequence,
                    model_to_native_row(&parent),
                    &owner,
                    None,
                )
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
            .all(self.read_connection()?)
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
        let mut roots: Vec<u64> = self
            .live_derived
            .0
            .lock()
            .expect("live directory aliases")
            .active_roots
            .iter()
            .filter_map(|((m, _), &anchor)| (m == mount).then_some(anchor as u64))
            .collect();
        roots.sort_unstable();
        roots.dedup();
        roots
    }

    /// Select the changed names in each affected native directory.
    /// Directories with no native clients can see the durable switch directly.
    pub async fn live_changes(
        &self,
        request: &GenerationSwitch,
        held: &[OccurrenceId],
    ) -> CatalogResult<Vec<LiveChange>> {
        let mount = &request.next.mount_id;
        let tx = self.attribute_read_snapshot().await?;
        let result = async {
            let next = load(&tx, mount, &request.next.generation_id).await?;
            if next.phase != "ready" || next.boundary_id != request.next.boundary_id {
                return Err(CatalogError::Conflict);
            }
            let has_unlinks = unlink::has_removals(&tx, mount, &next.boundary_id).await?;
            let mut changes = Vec::new();
            for id in held.iter().rev().copied() {
                let Some(directory) = self.live_derived.get(mount, id) else {
                    continue;
                };
                if directory.boundary != next.boundary_id {
                    continue;
                }
                let old = match Snapshot::load(&tx, mount, directory.clone(), None).await {
                    Ok(old) => old,
                    Err(CatalogError::NotFound | CatalogError::StaleDirectory) => continue,
                    Err(error) => return Err(error),
                };
                let (after, copied) = if let Some(file) = directory.file {
                    let mut rows = shared::find_reachable_dirs_by_file_id(
                        &tx,
                        mount,
                        next.gen_seq,
                        next.root_inode,
                        file,
                    )
                    .await?;
                    if rows.len() > 1 {
                        return Err(CatalogError::Conflict);
                    }
                    let Some(next_row) = rows.pop() else {
                        continue;
                    };
                    let after = (next_row.children_gen, next_row.children_parent_inode);
                    let copied = (old.children_gen, old.children_parent) == after;
                    (after, copied)
                } else {
                    ((next.gen_seq, next.root_inode), false)
                };
                if copied && !has_unlinks {
                    // Identical backing subtree pointers prove unchanged children.
                    continue;
                }
                let before = (old.children_gen, old.children_parent);
                let parent_file_id = directory
                    .file
                    .map_or(directory.anchor_file, |file| FileId(file as u64));
                let acknowledged = if has_unlinks {
                    old.acknowledged_removals(&tx, parent_file_id, None).await?
                } else {
                    Vec::new()
                };
                let mut additions = if copied {
                    Vec::new()
                } else {
                    changed_children(&tx, mount, before, after).await?
                };
                additions
                    .retain(|row| !acknowledged.iter().any(|removal| removal.hides(&next, row)));
                for removal in &acknowledged {
                    if removal.pending_in(&old.generation)
                        && !removal.pending_in(&next)
                        && !additions
                            .iter()
                            .any(|row| row.native.entry.name == removal.name())
                    {
                        // The replica can apply removal and restoration before
                        // compiling either one. That name was still absent to
                        // native lookups and needs an actual install callback.
                        let prior =
                            read::named_child(&tx, mount, before.0, before.1, removal.name()).await;
                        match prior {
                            Ok(row) if removal.matches(&row) => {}
                            Ok(_) | Err(CatalogError::NotFound) => continue,
                            Err(error) => return Err(error),
                        }
                        match read::named_child(&tx, mount, after.0, after.1, removal.name()).await
                        {
                            Ok(row)
                                if !acknowledged
                                    .iter()
                                    .any(|receipt| receipt.hides(&next, &row)) =>
                            {
                                additions.push(row);
                            }
                            Ok(_) | Err(CatalogError::NotFound) => {}
                            Err(error) => return Err(error),
                        }
                    }
                }
                let mut removals = if copied {
                    Vec::new()
                } else {
                    changed_children(&tx, mount, after, before).await?
                };
                // The successful local unlink already owns the native
                // removal. Do not race it with another native syscall when
                // that command later reaches the replicated view.
                removals.retain(|row| {
                    !acknowledged
                        .iter()
                        .any(|removal| removal.hides(&old.generation, row))
                });
                if additions.is_empty() && removals.is_empty() {
                    continue;
                }
                let mut generation = next.clone();
                generation.public_inode = Some(directory.anchor);
                let upcoming = Snapshot {
                    directory,
                    generation,
                    children_gen: after.0,
                    children_parent: after.1,
                    row: None,
                };
                let owner = crate::native::config(&tx, mount).await?;
                let ancestors = self.live_ancestry(&tx, mount, &old).await?;
                for (kind, scope, entries) in [
                    (LiveChangeKind::Addition, &upcoming, additions),
                    (LiveChangeKind::Removal, &old, removals),
                ] {
                    let shared_file_ids: Vec<i64> = entries
                        .iter()
                        .filter(|row| {
                            row.native.entry.kind == 2
                                && row.generation_sequence != scope.generation.gen_seq
                        })
                        .map(|row| row.native.entry.file_id)
                        .collect();
                    let overrides = if shared_file_ids.is_empty() {
                        BTreeMap::new()
                    } else {
                        shared::link_overrides(
                            &tx,
                            mount,
                            scope.generation.gen_seq,
                            &shared_file_ids,
                        )
                        .await?
                    };
                    for row in entries {
                        let link_override = overrides.get(&row.native.entry.file_id).copied();
                        let mut member = scope.child(
                            self,
                            row.generation_sequence,
                            row.native,
                            &owner,
                            link_override,
                        )?;
                        member.parent_file_id = parent_file_id;
                        changes.push(LiveChange {
                            kind,
                            ancestors: ancestors.clone(),
                            member,
                            previous_generation: old.generation.generation_id.clone(),
                        });
                    }
                }
            }
            Ok(changes)
        }
        .await;
        sql::finish(tx, result).await
    }

    /// Defer visible membership only where an already presented directory
    /// needs a native event. Call under the host's snapshot publication fence.
    pub fn defer_live_changes(
        &self,
        mount: &str,
        changes: &[LiveChange],
    ) -> CatalogResult<DeferredLiveChanges> {
        let mut directories = BTreeMap::new();
        for change in changes {
            let deferred = directories
                .entry((mount.to_owned(), change.member.entry.parent))
                .or_insert_with(|| DeferredDirectory {
                    generation: change.previous_generation.clone(),
                    pending: BTreeSet::new(),
                });
            if deferred.generation != change.previous_generation
                || !deferred.pending.insert(change.member.entry.name.clone())
            {
                return Err(CatalogError::Conflict);
            }
        }
        let mut aliases = self.live_derived.0.lock().expect("live directory aliases");
        if directories
            .keys()
            .any(|key| aliases.deferred.contains_key(key))
        {
            return Err(CatalogError::Conflict);
        }
        let parents = directories
            .iter()
            .map(|((_, parent), directory)| (*parent, directory.generation.clone()))
            .collect();
        aliases.deferred.extend(directories);
        Ok(DeferredLiveChanges {
            boundaries: self.live_derived.clone(),
            mount: mount.to_owned(),
            parents,
        })
    }

    pub fn deferred_live_generations(&self, mount: &str) -> BTreeSet<String> {
        self.live_derived
            .0
            .lock()
            .expect("live directory aliases")
            .deferred
            .range((mount.to_owned(), OccurrenceId(0))..=(mount.to_owned(), OccurrenceId(u64::MAX)))
            .map(|(_, directory)| directory.generation.clone())
            .collect()
    }

    /// Update lookup for the exact native name. The parent starts selecting
    /// the new generation for enumeration after its final name is settled.
    pub fn reveal_live_change(&self, mount: &str, change: &LiveChange) -> CatalogResult<()> {
        let mut aliases = self.live_derived.0.lock().expect("live directory aliases");
        let key = (mount.to_owned(), change.member.entry.parent);
        let directory = aliases
            .deferred
            .get_mut(&key)
            .ok_or(CatalogError::Conflict)?;
        if directory.generation != change.previous_generation
            || !directory.pending.remove(&change.member.entry.name)
        {
            return Err(CatalogError::Conflict);
        }
        if directory.pending.is_empty() {
            aliases.deferred.remove(&key);
        }
        Ok(())
    }

    async fn live_ancestry(
        &self,
        tx: &DatabaseTransaction,
        mount: &str,
        scope: &Snapshot,
    ) -> CatalogResult<Vec<(String, FileId)>> {
        let mut current = scope.attributes(tx, self).await?.entry;
        let mut steps = Vec::new();
        for _ in 0..crate::MAX_DEPTH {
            if current.occurrence_id == OccurrenceId::ROOT {
                steps.reverse();
                return Ok(steps);
            }
            steps.push((current.name, current.file_id));
            let parent = current.parent;
            current = if let Some(directory) = self.live_derived.get(mount, parent) {
                Snapshot::load(tx, mount, directory, None)
                    .await?
                    .attributes(tx, self)
                    .await?
                    .entry
            } else {
                sql::snapshot(&sql::entry(tx, mount, parent).await?)?
            };
        }
        Err(CatalogError::Capacity)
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
            let next_gen_seq = next.gen_seq;
            let mut row = next.into_active_model();
            row.phase = Set("current".into());
            row.public_inode = Set(Some(anchor.occurrence_id));
            let generation = row.generation_id.as_ref().clone();
            row.update(&tx).await?;
            shared::commit_subtrees(&tx, mount, next_gen_seq).await?;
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
            let generation = self.live_derived.deferred(mount, id, None);
            let observed = Snapshot::load(&tx, mount, directory, generation.as_deref())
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
            let component = match name {
                "." | ".." => None,
                _ => Some(names::component(name)?),
            };
            let generation = self
                .live_derived
                .deferred(mount, parent, component.as_deref());
            let snapshot = Snapshot::load(&tx, mount, directory, generation.as_deref()).await?;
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
                        snapshot.children_gen,
                        snapshot.children_parent,
                        name,
                    )
                    .await?;
                    if row.native.entry.kind == 2
                        && snapshot
                            .acknowledged_removals(
                                &tx,
                                current.entry.file_id,
                                Some(&row.native.entry.name),
                            )
                            .await?
                            .iter()
                            .any(|removal| removal.hides(&snapshot.generation, &row))
                    {
                        return Err(CatalogError::NotFound);
                    }
                    let link_override = if row.native.entry.kind == 2
                        && row.generation_sequence != snapshot.generation.gen_seq
                    {
                        shared::link_override_one(
                            &tx,
                            mount,
                            snapshot.generation.gen_seq,
                            row.native.entry.file_id,
                        )
                        .await?
                    } else {
                        None
                    };
                    let owner = crate::native::config(&tx, mount).await?;
                    snapshot.child(
                        self,
                        row.generation_sequence,
                        row.native,
                        &owner,
                        link_override,
                    )?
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
            let generation = self.live_derived.deferred(mount, id, None);
            let snapshot = Snapshot::load(&tx, mount, directory, generation.as_deref()).await?;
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
            let deferred = self.live_derived.deferred(mount, request.directory, None);
            let snapshot =
                Snapshot::load(&tx, mount, directory, generation.or(deferred.as_deref())).await?;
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
                snapshot.children_gen,
                snapshot.children_parent,
                request.after,
                request.limit,
            )
            .await?;
            let removals = snapshot
                .acknowledged_removals(&tx, current.entry.file_id, None)
                .await?;
            let overrides = if snapshot.children_gen != snapshot.generation.gen_seq {
                let file_ids: Vec<i64> = rows
                    .iter()
                    .filter(|row| row.native.entry.kind == 2)
                    .map(|row| row.native.entry.file_id)
                    .collect();
                if file_ids.is_empty() {
                    BTreeMap::new()
                } else {
                    shared::link_overrides(&tx, mount, snapshot.generation.gen_seq, &file_ids)
                        .await?
                }
            } else {
                BTreeMap::new()
            };
            let entries = rows
                .into_iter()
                .filter(|row| {
                    !removals
                        .iter()
                        .any(|removal| removal.hides(&snapshot.generation, row))
                })
                .map(|row| {
                    let link_override = overrides.get(&row.native.entry.file_id).copied();
                    snapshot.child(
                        self,
                        row.generation_sequence,
                        row.native,
                        &owner,
                        link_override,
                    )
                })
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

async fn changed_children(
    tx: &DatabaseTransaction,
    mount: &str,
    before: (i64, i64),
    after: (i64, i64),
) -> CatalogResult<Vec<read::StoredRow>> {
    use vfs_entry::Column as V;
    let prior = Alias::new("prior_child");
    let existing = Query::select()
        .expr(Expr::val(1))
        .from_as(vfs_entry::Entity, prior.clone())
        .and_where(Expr::col((prior.clone(), V::MountId)).eq(mount))
        .and_where(Expr::col((prior.clone(), V::GenerationSequence)).eq(before.0))
        .and_where(Expr::col((prior.clone(), V::ParentInode)).eq(before.1))
        .and_where(
            Expr::col((prior, V::Name))
                .eq(Expr::col((Alias::new("weft_mount_vfs_entry"), V::Name))),
        )
        .to_owned();
    Ok(read::scoped_children(mount, after.0, after.1)
        .filter(Expr::exists(existing).not())
        .order_by_asc(V::SortOrder)
        .into_model()
        .all(tx)
        .await?)
}
