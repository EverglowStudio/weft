use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
};
#[derive(Default)]
pub struct Stats {
    pub calls: AtomicU32,
    pub watches: AtomicU32,
    pub buffered: AtomicU64,
    pub sent: AtomicU64,
    pub received: AtomicU64,
    pub stale: AtomicU64,
    pub closed: AtomicBool,
}
impl Stats {
    pub fn call(self: &Arc<Self>) -> Guard {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Guard(self.clone(), false)
    }
    pub fn watch(self: &Arc<Self>) -> Guard {
        self.watches.fetch_add(1, Ordering::Relaxed);
        Guard(self.clone(), true)
    }
}
pub struct Guard(Arc<Stats>, bool);
impl Drop for Guard {
    fn drop(&mut self) {
        if self.1 {
            self.0.watches.fetch_sub(1, Ordering::Relaxed);
        } else {
            self.0.calls.fetch_sub(1, Ordering::Relaxed);
        }
    }
}
