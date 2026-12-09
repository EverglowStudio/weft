//! Exact identities granted to the native session. Catalog history supplies
//! the immutable attributes/content; a vnode does not own an open file or an
//! entire copy of the catalog row. Delivery tokens survive until exact reclaim.
use crate::{Error, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use uuid::Uuid;
use weft_mount_bridge::{ItemRequest, MountSession};
use weft_mount_catalog::{Entry, EntryKind, OccurrenceId};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct NativeIdentity {
    // Sort directories together for generation retirement. Scanning a tree of
    // files must not force a scan of all native file tokens on each wakeup.
    directory: bool,
    occurrence: OccurrenceId,
    file_id: u64,
    incarnation: u64,
}

impl NativeIdentity {
    fn from_entry(entry: &Entry) -> Self {
        Self {
            directory: entry.kind == EntryKind::Directory,
            occurrence: entry.occurrence_id,
            file_id: entry.file_id.0,
            incarnation: entry.native_incarnation,
        }
    }

    fn matches(self, target: &ItemRequest) -> bool {
        self.occurrence.0 == target.item.occurrence_id
            && self.file_id == target.item.file_id
            && self.incarnation == target.native_incarnation
    }
}

#[derive(Default)]
pub(super) struct NativeItems {
    session: Option<MountSession>,
    tokens: BTreeMap<Uuid, NativeIdentity>,
    references: BTreeMap<NativeIdentity, usize>,
    // Only surviving retired leaves need a wakeup on reclaim or close.
    watched: BTreeMap<OccurrenceId, Arc<str>>,
    changed: BTreeMap<Arc<str>, BTreeSet<OccurrenceId>>,
}

impl NativeItems {
    pub(super) fn retain(&mut self, session: &MountSession, entry: &Entry) -> Result<String> {
        if self.session.as_ref().is_some_and(|live| live != session) {
            return Err(Error::Stale);
        }
        let key = NativeIdentity::from_entry(entry);
        let count = self.references.entry(key).or_default();
        *count = count
            .checked_add(1)
            .ok_or_else(|| super::capacity("host_native_retains", *count, usize::MAX))?;
        self.session.get_or_insert_with(|| session.clone());
        let token = Uuid::now_v7();
        self.tokens.insert(token, key);
        Ok(token.to_string())
    }

    pub(super) fn contains(&self, session: &MountSession, entry: &Entry) -> bool {
        self.session.as_ref() == Some(session)
            && self
                .references
                .contains_key(&NativeIdentity::from_entry(entry))
    }

    pub(super) fn reclaim(&mut self, target: &ItemRequest, token: Uuid) -> Result<bool> {
        let Some(&key) = self.tokens.get(&token) else {
            return Ok(false);
        };
        if self.session.as_ref() != Some(&target.session) || !key.matches(target) {
            return Err(Error::Conflict);
        }
        self.tokens.remove(&token);
        let count = self.references.get_mut(&key).expect("live native token");
        *count -= 1;
        if *count == 0 {
            self.references.remove(&key);
            self.file_released(key.occurrence);
            return Ok(true);
        }
        Ok(false)
    }

    pub(super) fn watch_file(&mut self, inode: OccurrenceId, generation: &Arc<str>) {
        self.watched.insert(inode, generation.clone());
    }

    pub(super) fn file_released(&mut self, inode: OccurrenceId) {
        if let Some(id) = self.watched.remove(&inode) {
            self.changed.entry(id).or_default().insert(inode);
        }
    }

    pub(super) fn has_changes(&self, id: &str) -> bool {
        self.changed.contains_key(id)
    }

    pub(super) fn reset_changes(&mut self, id: &str) {
        self.changed.remove(id);
    }

    pub(super) fn changed_files(&mut self, id: &str) -> Vec<OccurrenceId> {
        let Some(changes) = self.changed.get_mut(id) else {
            return Vec::new();
        };
        let batch = (0..weft_mount_catalog::RETIRING_BATCH_LIMIT)
            .map_while(|_| changes.pop_first())
            .collect();
        if changes.is_empty() {
            self.changed.remove(id);
        }
        batch
    }

    pub(super) fn has_files(&self) -> bool {
        self.references
            .keys()
            .next()
            .is_some_and(|key| !key.directory)
    }

    pub(super) fn holds_file(&self, occurrence: OccurrenceId) -> bool {
        self.holds(occurrence, false)
    }

    pub(super) fn shared_files_for_ordinal(&self, ordinal: i64) -> Vec<OccurrenceId> {
        let first = NativeIdentity {
            directory: false,
            occurrence: OccurrenceId(0),
            file_id: 0,
            incarnation: 0,
        };
        let end = NativeIdentity {
            directory: true,
            occurrence: OccurrenceId(0),
            file_id: 0,
            incarnation: 0,
        };
        let mut files: Vec<_> = self
            .references
            .range(first..end)
            .filter_map(|(key, _)| {
                (weft_mount_catalog::shared_occurrence_ordinal(key.occurrence) == Some(ordinal))
                    .then_some(key.occurrence)
            })
            .collect();
        files.dedup();
        files
    }

    pub(super) fn holds_directory(&self, occurrence: OccurrenceId) -> bool {
        self.holds(occurrence, true)
    }

    fn holds(&self, occurrence: OccurrenceId, directory: bool) -> bool {
        let first = NativeIdentity {
            directory,
            occurrence,
            file_id: 0,
            incarnation: 0,
        };
        self.references
            .range(first..)
            .next()
            .is_some_and(|(key, _)| key.directory == directory && key.occurrence == occurrence)
    }

    pub(super) fn directories(&self) -> Vec<OccurrenceId> {
        let first = NativeIdentity {
            directory: true,
            occurrence: OccurrenceId(0),
            file_id: 0,
            incarnation: 0,
        };
        let mut dirs: Vec<_> = self
            .references
            .range(first..)
            .map(|(key, _)| key.occurrence)
            .collect();
        dirs.dedup();
        dirs
    }

    pub(super) fn clear(&mut self) {
        *self = Self::default();
    }

    #[cfg(all(test, target_os = "macos"))]
    pub(super) fn contains_key(&self, token: &str) -> bool {
        Uuid::parse_str(token).is_ok_and(|key| self.tokens.contains_key(&key))
    }
    #[cfg(all(test, target_os = "macos"))]
    pub(super) fn len(&self) -> usize {
        self.tokens.len()
    }
}
