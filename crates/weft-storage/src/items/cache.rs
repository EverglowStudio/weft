use super::{ItemSpaceKey, MAX_ITEM_CACHE_BYTES, MAX_ITEM_CACHE_SPACES};
use loro::LoroDoc;
use std::collections::VecDeque;

struct Entry {
    key: ItemSpaceKey,
    head: i64,
    charge: usize,
    doc: LoroDoc,
}

/// Bounded by entry count and a charge for history, projection bytes, and operations.
/// This charge is a retention budget, not a measurement of Loro's process RSS.
/// A writer takes ownership before editing; failed candidates never reenter the cache.
#[derive(Default)]
pub(crate) struct ItemCache {
    entries: VecDeque<Entry>,
    bytes: usize,
}

impl ItemCache {
    pub(super) fn take(&mut self, key: &ItemSpaceKey, head: i64) -> Option<LoroDoc> {
        let i = self.entries.iter().position(|entry| &entry.key == key)?;
        let entry = self.entries.remove(i)?;
        self.bytes -= entry.charge;
        (entry.head == head).then_some(entry.doc)
    }

    pub(super) fn invalidate(&mut self, key: &ItemSpaceKey) {
        let _ = self.take(key, -1);
    }

    pub(super) fn insert(&mut self, key: ItemSpaceKey, head: i64, charge: usize, doc: LoroDoc) {
        self.invalidate(&key);
        if charge > MAX_ITEM_CACHE_BYTES {
            return;
        }
        while self.entries.len() >= MAX_ITEM_CACHE_SPACES
            || self.bytes + charge > MAX_ITEM_CACHE_BYTES
        {
            let Some(old) = self.entries.pop_front() else {
                break;
            };
            self.bytes -= old.charge;
        }
        self.bytes += charge;
        self.entries.push_back(Entry {
            key,
            head,
            charge,
            doc,
        });
    }
}
