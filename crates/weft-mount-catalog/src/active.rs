use crate::{ActiveStats, CatalogError, CatalogResult, Entry, EntryKind, OccurrenceId};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use tokio::sync::watch;
use weft_storage::items::ItemFile;

struct State {
    counts: BTreeMap<(OccurrenceId, u64), usize>,
    leases: usize,
    peak: usize,
    limit: usize,
    closed: bool,
    failure: Option<CatalogError>,
}

struct Inner {
    state: Mutex<State>,
    changed: watch::Sender<u64>,
}

/// One instance per mounted session. Enumeration has no implicit lookup retain.
/// Hosts retain before handing an item to the OS; in-flight replies and open
/// objects keep their lease until actual callback/reader/writeback completion.
#[derive(Clone)]
pub struct ActiveEntries(Arc<Inner>);

impl ActiveEntries {
    pub fn new(max_entries: usize) -> CatalogResult<Self> {
        if max_entries == 0 {
            return Err(CatalogError::Invalid);
        }
        let (changed, _) = watch::channel(0);
        Ok(Self(Arc::new(Inner {
            state: Mutex::new(State {
                counts: BTreeMap::new(),
                leases: 0,
                peak: 0,
                limit: max_entries,
                closed: false,
                failure: None,
            }),
            changed,
        })))
    }

    pub fn retain(&self, entry: Entry) -> CatalogResult<EntryLease> {
        let mut state = self.0.state.lock().unwrap_or_else(|p| p.into_inner());
        if state.closed {
            return Err(CatalogError::Closed);
        }
        if state.leases >= state.limit {
            return Err(CatalogError::Capacity);
        }
        let leases = state.leases.checked_add(1).ok_or(CatalogError::Capacity)?;
        let count = state
            .counts
            .get(&(entry.occurrence_id, entry.native_incarnation))
            .copied()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or(CatalogError::Capacity)?;
        state
            .counts
            .insert((entry.occurrence_id, entry.native_incarnation), count);
        state.leases = leases;
        state.peak = state.peak.max(state.counts.len());
        Ok(EntryLease {
            registry: self.clone(),
            entry,
        })
    }

    pub fn stats(&self) -> ActiveStats {
        let state = self.0.state.lock().unwrap_or_else(|p| p.into_inner());
        ActiveStats {
            entries: state.counts.len(),
            leases: state.leases,
            peak_entries: state.peak,
            closed: state.closed,
        }
    }

    pub fn begin_close(&self) {
        self.0
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .closed = true;
        self.0
            .changed
            .send_modify(|revision| *revision = revision.wrapping_add(1));
    }

    /// Drain real leases; never clear counters to manufacture a successful close.
    /// Repeated closes retain the first failure supplied by an owned completion.
    pub async fn close(&self) -> CatalogResult<()> {
        let mut changed = self.0.changed.subscribe();
        self.begin_close();
        loop {
            {
                let state = self.0.state.lock().unwrap_or_else(|p| p.into_inner());
                if state.leases == 0 {
                    return state.failure.clone().map_or(Ok(()), Err);
                }
            }
            changed.changed().await.map_err(|_| CatalogError::Closed)?;
        }
    }
}

/// An occurrence retain. A snapshot is immutable even after catalog replacement.
pub struct EntryLease {
    registry: ActiveEntries,
    entry: Entry,
}

impl EntryLease {
    pub fn entry(&self) -> &Entry {
        &self.entry
    }

    pub fn open_file(self) -> CatalogResult<OpenFile> {
        if !self.entry.present {
            return Err(CatalogError::NotFound);
        }
        self.open_retained_file()
    }

    /// The host must first validate an actual retained native session/occurrence/
    /// FileId/incarnation. Unlinked and replaced objects remain openable through
    /// that exact identity; ordinary namespace open keeps its presence check.
    pub fn open_retained_file(self) -> CatalogResult<OpenFile> {
        if self.entry.kind != EntryKind::File || self.entry.file.is_none() {
            return Err(CatalogError::NotFile);
        }
        Ok(OpenFile(self))
    }

    /// Call after the associated owned operation has actually drained. The
    /// original typed/SQL cause is retained for the session's explicit close.
    pub fn finish(self, result: CatalogResult<()>) -> CatalogResult<()> {
        if let Err(error) = &result {
            self.registry
                .0
                .state
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .failure
                .get_or_insert_with(|| error.clone());
        }
        drop(self);
        result
    }
}

impl Drop for EntryLease {
    fn drop(&mut self) {
        let mut state = self
            .registry
            .0
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if let Some(count) = state
            .counts
            .get_mut(&(self.entry.occurrence_id, self.entry.native_incarnation))
        {
            *count -= 1;
            if *count == 0 {
                state
                    .counts
                    .remove(&(self.entry.occurrence_id, self.entry.native_incarnation));
            }
            state.leases -= 1;
        }
        drop(state);
        self.registry
            .0
            .changed
            .send_modify(|revision| *revision = revision.wrapping_add(1));
    }
}

/// Fixed graph identity and immutable bytes metadata for `weft-file-cache`/`weft-writeback`. This is not a
/// CAS pin: the consumer must acquire and drain its real reader/staging pin.
pub struct OpenFile(EntryLease);

impl OpenFile {
    pub fn entry(&self) -> &Entry {
        self.0.entry()
    }
    pub fn file(&self) -> &ItemFile {
        self.0
            .entry
            .file
            .as_ref()
            .expect("open_file validates file metadata")
    }
    pub fn finish(self, result: CatalogResult<()>) -> CatalogResult<()> {
        self.0.finish(result)
    }
}
