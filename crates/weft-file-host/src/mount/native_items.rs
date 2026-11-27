//! Exact identities granted to the native session. Catalog history supplies
//! the immutable attributes/content; a vnode does not own an open file or an
//! entire copy of the catalog row. Delivery tokens survive until exact reclaim.
use crate::{Error, Result};
use std::collections::BTreeMap;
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
            return Ok(true);
        }
        Ok(false)
    }

    pub(super) fn held_occurrences(&self) -> Vec<OccurrenceId> {
        self.references.keys().map(|key| key.occurrence).collect()
    }

    pub(super) fn holds_directory(&self, occurrence: OccurrenceId) -> bool {
        let first = NativeIdentity {
            directory: true,
            occurrence,
            file_id: 0,
            incarnation: 0,
        };
        self.references
            .range(first..)
            .next()
            .is_some_and(|(key, _)| key.occurrence == occurrence)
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
