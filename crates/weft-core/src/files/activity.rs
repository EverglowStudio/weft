//! Pressure from live use guards of one node's attached CAS.
use std::{fmt, time::Instant};
use tokio::sync::watch;

#[derive(Clone, Copy, Debug)]
pub struct FileActivity {
    pub active: usize,
    pub generation: u64,
    pub changed_at: Instant,
}

impl Default for FileActivity {
    fn default() -> Self {
        Self {
            active: 0,
            generation: 0,
            changed_at: Instant::now(),
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct Activity {
    changes: watch::Sender<FileActivity>,
}

impl Default for Activity {
    fn default() -> Self {
        Self {
            changes: watch::channel(FileActivity::default()).0,
        }
    }
}

impl Activity {
    pub(super) fn enter(&self) -> ActiveUse {
        self.changes.send_modify(|state| {
            state.active += 1;
            state.generation = state.generation.wrapping_add(1);
            state.changed_at = Instant::now();
        });
        ActiveUse(self.clone())
    }

    pub(super) fn snapshot(&self) -> FileActivity {
        *self.changes.borrow()
    }
}

pub(super) struct ActiveUse(Activity);

impl fmt::Debug for ActiveUse {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.write_str("ActiveUse")
    }
}

impl Drop for ActiveUse {
    fn drop(&mut self) {
        self.0.changes.send_modify(|state| {
            state.active -= 1;
            state.generation = state.generation.wrapping_add(1);
            state.changed_at = Instant::now();
        });
    }
}

impl super::FileStore {
    /// Covers pending and held use guards on this attached store and its clones.
    /// Independent processes still participate in filesystem exclusion.
    pub fn activity(&self) -> FileActivity {
        self.activity.snapshot()
    }

    pub async fn activity_changed_since(&self, generation: u64) -> FileActivity {
        let mut changed = self.activity.changes.subscribe();
        loop {
            let state = *changed.borrow_and_update();
            if state.generation != generation {
                return state;
            }
            changed
                .changed()
                .await
                .expect("attached CAS owns the activity publisher");
        }
    }
}
