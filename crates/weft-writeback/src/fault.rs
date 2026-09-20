//! Private, test-only boundary controls. None are present in production builds.
use std::sync::{
    Arc,
    atomic::{AtomicU8, Ordering},
};

#[derive(Clone, Copy, Debug)]
#[repr(u8)]
pub(crate) enum Fault {
    DiskFull = 1,
    SyncUncertain = 2,
    PublishSql = 3,
    CleanupSync = 4,
    RootParentSync = 5,
    OwnerFileSync = 6,
    OwnerDirectorySync = 7,
    InitializingFileSync = 8,
    InitializingDirectorySync = 9,
}

#[derive(Clone, Default)]
pub(crate) struct Faults(Arc<AtomicU8>);
impl Faults {
    pub fn arm(&self, fault: Fault) {
        self.0.store(fault as u8, Ordering::SeqCst);
    }
    pub fn take(&self, fault: Fault) -> bool {
        self.0
            .compare_exchange(fault as u8, 0, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
    }

    /// Fail before the named sync syscall, not after a successful barrier.
    pub fn before_sync(&self, fault: Fault) -> std::io::Result<()> {
        if self.take(fault) {
            return Err(std::io::Error::other(format!(
                "injected {fault:?} failure before sync_all"
            )));
        }
        Ok(())
    }
}

/// The test runner waits for a durable marker then sends SIGKILL to this child.
/// Environment variables are set only by Command::env, never process-global mutation.
pub(crate) fn boundary(name: &str) {
    if std::env::var("WEFT_WRITEBACK_CRASH_AT").ok().as_deref() != Some(name) {
        return;
    }
    let path = std::env::var_os("WEFT_WRITEBACK_MARKER").expect("child marker path");
    let mut file = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(path)
        .expect("child marker");
    std::io::Write::write_all(&mut file, name.as_bytes()).expect("write marker");
    file.sync_all().expect("sync marker");
    loop {
        std::thread::park();
    }
}
