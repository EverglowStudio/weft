use super::{Error, ProcessCapacity};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

const LOCK_FILE: &str = "process-budget.lock";
const BUDGET_FILE: &str = "process-budget.json";
const HOLDERS_DIR: &str = "process-budget-holders";
const MAX_HOLDER_ID_BYTES: usize = 256;
const MAX_INCARNATION_ID_BYTES: usize = 128;

/// Process-slot counts attributed to a single holder incarnation in a [`SharedCapacityLedger`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HolderCounts {
    pub resident: usize,
    pub starting: usize,
    pub exiting: usize,
    pub reserved: usize,
}

impl HolderCounts {
    pub fn total(&self) -> usize {
        self.resident
            .saturating_add(self.starting)
            .saturating_add(self.exiting)
            .saturating_add(self.reserved)
    }

    fn checked_total(&self) -> Option<usize> {
        self.resident
            .checked_add(self.starting)?
            .checked_add(self.exiting)?
            .checked_add(self.reserved)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct HolderEntry {
    holder_id: String,
    pid: u32,
    counts: HolderCounts,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct BudgetState {
    limit: usize,
    holders: BTreeMap<String, HolderEntry>,
}

/// Multi-process capacity ledger coordinating the global plugin/worker slot limit
/// across coexisting hosts and detached transfer workers on one data root.
///
/// Liveness is tracked by per-incarnation exclusive OS file locks under
/// `<dir>/process-budget-holders/<incarnation_id>.lock` (`0600`), so pruning
/// works identically across containers with independent PID namespaces.
#[derive(Clone, Debug)]
pub struct SharedCapacityLedger {
    inner: Arc<LedgerInner>,
}

#[derive(Debug)]
struct LedgerInner {
    dir: PathBuf,
    lock_path: PathBuf,
    budget_path: PathBuf,
    holders_dir: PathBuf,
    limit: usize,
}

impl SharedCapacityLedger {
    /// Open or initialize `<dir>/process-budget.lock`, `<dir>/process-budget.json`,
    /// and `<dir>/process-budget-holders/`.
    pub fn open(dir: impl AsRef<Path>, limit: usize) -> io::Result<Self> {
        let dir = dir.as_ref();
        fs::create_dir_all(dir)?;
        let dir = fs::canonicalize(dir)?;
        let lock_path = dir.join(LOCK_FILE);
        let budget_path = dir.join(BUDGET_FILE);
        let holders_dir = ensure_holders_dir(&dir)?;
        let budget_lock = BudgetLock::acquire(&lock_path)?;
        let (state, dirty) = load_budget(&budget_path, &holders_dir, limit, &budget_lock)?;
        if dirty || !budget_path.exists() {
            write_budget_atomic(&dir, &budget_path, &state)?;
        }
        Ok(Self {
            inner: Arc::new(LedgerInner {
                dir,
                lock_path,
                budget_path,
                holders_dir,
                limit,
            }),
        })
    }

    pub fn limit(&self) -> usize {
        self.inner.limit
    }

    pub fn dir(&self) -> &Path {
        &self.inner.dir
    }

    /// Snapshot global totals across all live holder incarnations, pruning any
    /// holder whose exclusive incarnation lock file is no longer held.
    pub fn snapshot(&self) -> io::Result<ProcessCapacity> {
        let budget_lock = BudgetLock::acquire(&self.inner.lock_path)?;
        let (state, pruned) = load_budget(
            &self.inner.budget_path,
            &self.inner.holders_dir,
            self.inner.limit,
            &budget_lock,
        )?;
        if pruned {
            write_budget_atomic(&self.inner.dir, &self.inner.budget_path, &state)?;
        }
        let mut resident = 0usize;
        let mut starting = 0usize;
        let mut exiting = 0usize;
        let mut reserved = 0usize;
        for entry in state.holders.values() {
            resident = resident.saturating_add(entry.counts.resident);
            starting = starting.saturating_add(entry.counts.starting);
            exiting = exiting.saturating_add(entry.counts.exiting);
            reserved = reserved.saturating_add(entry.counts.reserved);
        }
        Ok(ProcessCapacity {
            limit: state.limit.min(self.inner.limit),
            resident,
            starting,
            exiting,
            reserved,
            executor_replicas: 0,
        })
    }

    /// Register a new live holder incarnation backed by an exclusive OS file lock
    /// at `<dir>/process-budget-holders/<incarnation_id>.lock`.
    pub fn register_holder(&self, holder_id: &str) -> Result<CapacityHolder, Error> {
        let incarnation_id = generate_incarnation_id();
        self.register_holder_with_incarnation(holder_id, &incarnation_id)
    }

    /// Register a live holder with an explicit `incarnation_id`, rejecting any
    /// duplicate live incarnation.
    pub fn register_holder_with_incarnation(
        &self,
        holder_id: &str,
        incarnation_id: &str,
    ) -> Result<CapacityHolder, Error> {
        validate_holder_id(holder_id)?;
        validate_incarnation_id(incarnation_id)?;
        let budget_lock = BudgetLock::acquire(&self.inner.lock_path)?;
        let (state, pruned) = load_budget(
            &self.inner.budget_path,
            &self.inner.holders_dir,
            self.inner.limit,
            &budget_lock,
        )?;
        if pruned {
            write_budget_atomic(&self.inner.dir, &self.inner.budget_path, &state)?;
        }
        if state.holders.contains_key(incarnation_id) {
            return Err(Error::Invalid("duplicate live capacity holder incarnation"));
        }
        let lock = IncarnationLock::acquire_exclusive(
            &self.inner.holders_dir,
            incarnation_id,
            &budget_lock,
        )?;
        Ok(CapacityHolder {
            ledger: self.clone(),
            holder_id: holder_id.to_owned(),
            incarnation_id: incarnation_id.to_owned(),
            lock: Some(lock),
        })
    }

    /// Reserve `count` slots for an external process under a fresh unique UUIDv7
    /// `incarnation_id` backed by an exclusive OS file lock. Dropping the returned
    /// guard releases only this incarnation's reserved slots and lock file.
    pub fn reserve_external(
        &self,
        holder_id: &str,
        count: usize,
    ) -> Result<ExternalSlotGuard, Error> {
        let incarnation_id = generate_incarnation_id();
        self.reserve_external_with_incarnation(holder_id, &incarnation_id, count)
    }

    /// Reserve `count` slots for an external process under an explicit
    /// `incarnation_id`, rejecting duplicate live incarnations.
    pub fn reserve_external_with_incarnation(
        &self,
        holder_id: &str,
        incarnation_id: &str,
        count: usize,
    ) -> Result<ExternalSlotGuard, Error> {
        validate_holder_id(holder_id)?;
        validate_incarnation_id(incarnation_id)?;
        let budget_lock = BudgetLock::acquire(&self.inner.lock_path)?;
        let (mut state, pruned) = load_budget(
            &self.inner.budget_path,
            &self.inner.holders_dir,
            self.inner.limit,
            &budget_lock,
        )?;
        if state.holders.contains_key(incarnation_id) {
            if pruned {
                write_budget_atomic(&self.inner.dir, &self.inner.budget_path, &state)?;
            }
            return Err(Error::Invalid("duplicate live capacity holder incarnation"));
        }
        let lock = IncarnationLock::acquire_exclusive(
            &self.inner.holders_dir,
            incarnation_id,
            &budget_lock,
        )?;
        let effective_limit = state.limit.min(self.inner.limit);
        let mut current_total = 0usize;
        for entry in state.holders.values() {
            let entry_total = match entry.counts.checked_total() {
                Some(total) => total,
                None => {
                    let _ = lock.release_under_budget_lock(&budget_lock);
                    return Err(Error::Capacity);
                }
            };
            current_total = match current_total.checked_add(entry_total) {
                Some(total) => total,
                None => {
                    let _ = lock.release_under_budget_lock(&budget_lock);
                    return Err(Error::Capacity);
                }
            };
        }
        let next_total = match current_total.checked_add(count) {
            Some(total) => total,
            None => {
                let _ = lock.release_under_budget_lock(&budget_lock);
                return Err(Error::Capacity);
            }
        };
        if next_total > effective_limit {
            if pruned {
                let _ = write_budget_atomic(&self.inner.dir, &self.inner.budget_path, &state);
            }
            let _ = lock.release_under_budget_lock(&budget_lock);
            return Err(Error::Capacity);
        }
        state.holders.insert(
            incarnation_id.to_owned(),
            HolderEntry {
                holder_id: holder_id.to_owned(),
                pid: std::process::id(),
                counts: HolderCounts {
                    resident: 0,
                    starting: 0,
                    exiting: 0,
                    reserved: count,
                },
            },
        );
        if let Err(error) = write_budget_atomic(&self.inner.dir, &self.inner.budget_path, &state) {
            let _ = lock.release_under_budget_lock(&budget_lock);
            return Err(error.into());
        }
        Ok(ExternalSlotGuard {
            ledger: self.clone(),
            holder_id: holder_id.to_owned(),
            incarnation_id: incarnation_id.to_owned(),
            count,
            lock: Some(lock),
        })
    }

    fn sync_incarnation(
        &self,
        incarnation_id: &str,
        holder_id: &str,
        counts: HolderCounts,
    ) -> Result<(), Error> {
        let new_self = counts.checked_total().ok_or(Error::Capacity)?;
        let budget_lock = BudgetLock::acquire(&self.inner.lock_path)?;
        let (mut state, pruned) = load_budget(
            &self.inner.budget_path,
            &self.inner.holders_dir,
            self.inner.limit,
            &budget_lock,
        )?;
        let effective_limit = state.limit.min(self.inner.limit);
        let prev_self = state
            .holders
            .get(incarnation_id)
            .map_or(0, |entry| entry.counts.total());
        let mut other_total = 0usize;
        for (id, entry) in &state.holders {
            if id != incarnation_id {
                other_total = other_total
                    .checked_add(entry.counts.checked_total().ok_or(Error::Capacity)?)
                    .ok_or(Error::Capacity)?;
            }
        }
        if new_self > prev_self {
            let delta = new_self - prev_self;
            let current_total = other_total.checked_add(prev_self).ok_or(Error::Capacity)?;
            let next_total = current_total.checked_add(delta).ok_or(Error::Capacity)?;
            if next_total > effective_limit {
                if pruned {
                    let _ = write_budget_atomic(&self.inner.dir, &self.inner.budget_path, &state);
                }
                return Err(Error::Capacity);
            }
        }
        state.holders.insert(
            incarnation_id.to_owned(),
            HolderEntry {
                holder_id: holder_id.to_owned(),
                pid: std::process::id(),
                counts,
            },
        );
        write_budget_atomic(&self.inner.dir, &self.inner.budget_path, &state)?;
        Ok(())
    }

    fn remove_incarnation(&self, incarnation_id: &str, lock: IncarnationLock) -> io::Result<()> {
        let budget_lock = BudgetLock::acquire(&self.inner.lock_path)?;
        let (mut state, pruned) = load_budget(
            &self.inner.budget_path,
            &self.inner.holders_dir,
            self.inner.limit,
            &budget_lock,
        )?;
        let removed = state.holders.remove(incarnation_id).is_some();
        let persist_result = if removed || pruned || !self.inner.budget_path.exists() {
            write_budget_atomic(&self.inner.dir, &self.inner.budget_path, &state)
        } else {
            Ok(())
        };
        let lock_result = lock.release_under_budget_lock(&budget_lock);
        persist_result.and(lock_result)
    }
}

/// Live holder incarnation owning an exclusive OS file lock under
/// `<dir>/process-budget-holders/<incarnation_id>.lock` until removed or dropped.
#[must_use = "dropping a CapacityHolder removes its ledger entry and releases its incarnation lock"]
pub struct CapacityHolder {
    ledger: SharedCapacityLedger,
    holder_id: String,
    incarnation_id: String,
    lock: Option<IncarnationLock>,
}

impl CapacityHolder {
    pub fn holder_id(&self) -> &str {
        &self.holder_id
    }

    pub fn incarnation_id(&self) -> &str {
        &self.incarnation_id
    }

    /// Atomically reconcile this incarnation's counts against the global limit.
    /// Fails with [`Error::Capacity`] without mutating existing holders when
    /// `sum(all live holders) + delta > limit`.
    pub fn sync(&self, counts: HolderCounts) -> Result<(), Error> {
        self.ledger
            .sync_incarnation(&self.incarnation_id, &self.holder_id, counts)
    }

    /// Remove this incarnation from the ledger and release/unlink its lock file.
    pub fn remove(mut self) -> io::Result<()> {
        let Some(lock) = self.lock.take() else {
            return Ok(());
        };
        self.ledger.remove_incarnation(&self.incarnation_id, lock)
    }
}

impl Drop for CapacityHolder {
    fn drop(&mut self) {
        if let Some(lock) = self.lock.take() {
            let _ = self.ledger.remove_incarnation(&self.incarnation_id, lock);
        }
    }
}

/// RAII reservation guard for detached workers sharing a [`SharedCapacityLedger`].
/// Bound strictly to a unique `incarnation_id` and its exclusive OS file lock so
/// dropping an older guard can never decrement a replacement worker's reservation.
#[must_use = "dropping an ExternalSlotGuard releases its reserved shared capacity slots"]
pub struct ExternalSlotGuard {
    ledger: SharedCapacityLedger,
    holder_id: String,
    incarnation_id: String,
    count: usize,
    lock: Option<IncarnationLock>,
}

impl ExternalSlotGuard {
    pub fn holder_id(&self) -> &str {
        &self.holder_id
    }

    pub fn incarnation_id(&self) -> &str {
        &self.incarnation_id
    }

    pub fn count(&self) -> usize {
        self.count
    }

    /// Explicitly release the reserved slots and incarnation lock, surfacing any I/O error.
    pub fn release(mut self) -> io::Result<()> {
        let Some(lock) = self.lock.take() else {
            return Ok(());
        };
        self.ledger.remove_incarnation(&self.incarnation_id, lock)
    }
}

impl Drop for ExternalSlotGuard {
    fn drop(&mut self) {
        if let Some(lock) = self.lock.take() {
            let _ = self.ledger.remove_incarnation(&self.incarnation_id, lock);
        }
    }
}

pub(super) fn generate_incarnation_id() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let unix_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    let mut raw = [0u8; 16];
    let ts = unix_ms.to_be_bytes();
    raw[..6].copy_from_slice(&ts[2..8]);

    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut rand_bytes = [0u8; 10];
    if File::open("/dev/urandom")
        .and_then(|mut urandom| urandom.read_exact(&mut rand_bytes))
        .is_err()
    {
        let pid = u64::from(std::process::id());
        let mix = seq
            .wrapping_mul(0x9E37_79B9_7F4A_7C15)
            .rotate_left(17)
            ^ pid.wrapping_mul(0xBF58_476D_1CE4_E5B9);
        rand_bytes[..8].copy_from_slice(&mix.to_be_bytes());
        rand_bytes[8..10].copy_from_slice(&(seq as u16).to_be_bytes());
    } else {
        // Mix a monotonic sequence into rand_a so same-millisecond calls never collide.
        rand_bytes[0] ^= (seq >> 8) as u8;
        rand_bytes[1] ^= seq as u8;
    }
    raw[6..16].copy_from_slice(&rand_bytes);
    // RFC 9562 UUIDv7 version (7) and variant (10xx).
    raw[6] = (raw[6] & 0x0f) | 0x70;
    raw[8] = (raw[8] & 0x3f) | 0x80;

    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(36);
    for (index, byte) in raw.iter().enumerate() {
        if matches!(index, 4 | 6 | 8 | 10) {
            out.push('-');
        }
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

fn validate_holder_id(holder_id: &str) -> Result<(), Error> {
    if holder_id.is_empty() || holder_id.len() > MAX_HOLDER_ID_BYTES {
        return Err(Error::Invalid("invalid capacity holder identity"));
    }
    Ok(())
}

fn is_valid_incarnation_id(incarnation_id: &str) -> bool {
    !incarnation_id.is_empty()
        && incarnation_id.len() <= MAX_INCARNATION_ID_BYTES
        && incarnation_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

fn validate_incarnation_id(incarnation_id: &str) -> Result<(), Error> {
    if !is_valid_incarnation_id(incarnation_id) {
        return Err(Error::Invalid("invalid capacity incarnation identity"));
    }
    Ok(())
}

fn ensure_holders_dir(dir: &Path) -> io::Result<PathBuf> {
    let holders_dir = dir.join(HOLDERS_DIR);
    match fs::symlink_metadata(&holders_dir) {
        Ok(metadata) if metadata.is_dir() => Ok(holders_dir),
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "process budget holders path is not a directory",
        )),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            match fs::DirBuilder::new().mode(0o700).create(&holders_dir) {
                Ok(()) => Ok(holders_dir),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    if fs::symlink_metadata(&holders_dir)?.is_dir() {
                        Ok(holders_dir)
                    } else {
                        Err(io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "process budget holders path is not a directory",
                        ))
                    }
                }
                Err(error) => Err(error),
            }
        }
        Err(error) => Err(error),
    }
}

fn regular_or_missing(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "process budget path is not a regular file",
        )),
        Err(error) => Err(error),
    }
}

struct BudgetLock {
    file: File,
    owner_pid: u32,
}

impl BudgetLock {
    fn acquire(path: &Path) -> io::Result<Self> {
        regular_or_missing(path)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(nix::libc::O_NOFOLLOW)
            .open(path)?;
        if !file.metadata()?.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "process budget lock path is not a regular file",
            ));
        }
        loop {
            match file.lock() {
                Ok(()) => {
                    return Ok(Self {
                        file,
                        owner_pid: std::process::id(),
                    });
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            }
        }
    }
}

impl Drop for BudgetLock {
    fn drop(&mut self) {
        if std::process::id() != self.owner_pid {
            return;
        }
        while let Err(error) = self.file.unlock() {
            if error.kind() != io::ErrorKind::Interrupted {
                break;
            }
        }
    }
}

struct IncarnationLock {
    file: File,
    path: PathBuf,
    owner_pid: u32,
}

impl IncarnationLock {
    fn acquire_exclusive(
        holders_dir: &Path,
        incarnation_id: &str,
        _budget: &BudgetLock,
    ) -> Result<Self, Error> {
        let path = holders_dir.join(format!("{incarnation_id}.lock"));
        regular_or_missing(&path)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(nix::libc::O_NOFOLLOW)
            .open(&path)?;
        if !file.metadata()?.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "incarnation lock path is not a regular file",
            )
            .into());
        }
        loop {
            match file.try_lock() {
                Ok(()) => {
                    return Ok(Self {
                        file,
                        path,
                        owner_pid: std::process::id(),
                    });
                }
                Err(fs::TryLockError::WouldBlock) => {
                    return Err(Error::Invalid("duplicate live capacity holder incarnation"));
                }
                Err(fs::TryLockError::Error(error))
                    if error.kind() == io::ErrorKind::Interrupted =>
                {
                    continue;
                }
                Err(fs::TryLockError::Error(error)) => return Err(error.into()),
            }
        }
    }

    fn release_under_budget_lock(mut self, _budget: &BudgetLock) -> io::Result<()> {
        let path = std::mem::take(&mut self.path);
        if self.owner_pid != 0 && std::process::id() == self.owner_pid {
            self.owner_pid = 0;
            while let Err(error) = self.file.unlock() {
                if error.kind() != io::ErrorKind::Interrupted {
                    break;
                }
            }
        }
        drop(self);
        if !path.as_os_str().is_empty() {
            match fs::remove_file(&path) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
}

impl Drop for IncarnationLock {
    fn drop(&mut self) {
        if self.owner_pid == 0 || std::process::id() != self.owner_pid {
            return;
        }
        while let Err(error) = self.file.unlock() {
            if error.kind() != io::ErrorKind::Interrupted {
                break;
            }
        }
    }
}

fn probe_and_reap_incarnation(
    holders_dir: &Path,
    incarnation_id: &str,
    _budget: &BudgetLock,
) -> io::Result<bool> {
    if !is_valid_incarnation_id(incarnation_id) {
        return Ok(false);
    }
    let lock_path = holders_dir.join(format!("{incarnation_id}.lock"));
    let metadata = match fs::symlink_metadata(&lock_path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    if !metadata.is_file() {
        return Ok(false);
    }
    let file = match OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(nix::libc::O_NOFOLLOW)
        .open(&lock_path)
    {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    if !file.metadata()?.is_file() {
        return Ok(false);
    }
    loop {
        match file.try_lock() {
            Ok(()) => {
                // Non-blocking lock succeeded -> the holder process has exited or crashed.
                // Unlock, close, and unlink the stale lock file while holding BudgetLock.
                while let Err(error) = file.unlock() {
                    if error.kind() != io::ErrorKind::Interrupted {
                        break;
                    }
                }
                drop(file);
                match fs::remove_file(&lock_path) {
                    Ok(()) => {}
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error),
                }
                return Ok(false);
            }
            Err(fs::TryLockError::WouldBlock) => {
                // OS flock is actively held by a live holder (cross-container safe).
                return Ok(true);
            }
            Err(fs::TryLockError::Error(error))
                if error.kind() == io::ErrorKind::Interrupted =>
            {
                continue;
            }
            Err(fs::TryLockError::Error(error)) => return Err(error),
        }
    }
}

fn sweep_orphaned_holder_locks(
    holders_dir: &Path,
    live_holders: &BTreeMap<String, HolderEntry>,
    budget: &BudgetLock,
) -> io::Result<()> {
    let entries = match fs::read_dir(holders_dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        let Some(incarnation_id) = name_str.strip_suffix(".lock") else {
            continue;
        };
        if live_holders.contains_key(incarnation_id) {
            continue;
        }
        // Leaves live unrecorded holders (WouldBlock) untouched; unlinks dead stale locks.
        let _ = probe_and_reap_incarnation(holders_dir, incarnation_id, budget)?;
    }
    Ok(())
}

fn load_budget(
    path: &Path,
    holders_dir: &Path,
    default_limit: usize,
    budget: &BudgetLock,
) -> io::Result<(BudgetState, bool)> {
    regular_or_missing(path)?;
    let mut state = match fs::read(path) {
        Ok(bytes) => {
            let text = std::str::from_utf8(&bytes).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "process budget file is not valid UTF-8",
                )
            })?;
            decode_budget_json(text)?
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => BudgetState {
            limit: default_limit,
            holders: BTreeMap::new(),
        },
        Err(error) => return Err(error),
    };
    let mut pruned = false;
    let mut live_holders = BTreeMap::new();
    for (incarnation_id, entry) in state.holders {
        if probe_and_reap_incarnation(holders_dir, &incarnation_id, budget)? {
            live_holders.insert(incarnation_id, entry);
        } else {
            pruned = true;
        }
    }
    state.holders = live_holders;
    sweep_orphaned_holder_locks(holders_dir, &state.holders, budget)?;
    Ok((state, pruned))
}

fn write_budget_atomic(dir: &Path, target: &Path, state: &BudgetState) -> io::Result<()> {
    regular_or_missing(target)?;
    let payload = encode_budget_json(state);
    let mut tmp = tempfile::Builder::new()
        .prefix(".process-budget-")
        .suffix(".tmp")
        .tempfile_in(dir)?;
    tmp.as_file()
        .set_permissions(fs::Permissions::from_mode(0o600))?;
    tmp.write_all(payload.as_bytes())?;
    tmp.as_file().sync_all()?;
    tmp.persist(target).map_err(|error| error.error)?;
    Ok(())
}

fn write_json_string(out: &mut String, value: &str) {
    out.push('"');
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                use std::fmt::Write as _;
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

fn encode_budget_json(state: &BudgetState) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(128 + state.holders.len() * 144);
    let _ = write!(out, "{{\"limit\":{},\"holders\":{{", state.limit);
    for (index, (incarnation_id, entry)) in state.holders.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        write_json_string(&mut out, incarnation_id);
        out.push_str(":{\"holder_id\":");
        write_json_string(&mut out, &entry.holder_id);
        let _ = write!(
            out,
            ",\"pid\":{},\"resident\":{},\"starting\":{},\"exiting\":{},\"reserved\":{}}}",
            entry.pid,
            entry.counts.resident,
            entry.counts.starting,
            entry.counts.exiting,
            entry.counts.reserved
        );
    }
    out.push_str("}}\n");
    out
}

fn decode_budget_json(input: &str) -> io::Result<BudgetState> {
    let mut parser = JsonParser::new(input);
    let state = parser.parse_budget()?;
    parser.skip_ws();
    if !parser.is_eof() {
        return Err(invalid_json("trailing content after process budget JSON"));
    }
    Ok(state)
}

fn invalid_json(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

struct JsonParser<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> JsonParser<'a> {
    fn new(input: &'a str) -> Self {
        Self {
            bytes: input.as_bytes(),
            pos: 0,
        }
    }

    fn is_eof(&self) -> bool {
        self.pos >= self.bytes.len()
    }

    fn skip_ws(&mut self) {
        while let Some(&b) = self.bytes.get(self.pos) {
            if matches!(b, b' ' | b'\t' | b'\r' | b'\n') {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn expect_byte(&mut self, expected: u8) -> io::Result<()> {
        self.skip_ws();
        match self.peek() {
            Some(b) if b == expected => {
                self.pos += 1;
                Ok(())
            }
            _ => Err(invalid_json("unexpected token in process budget JSON")),
        }
    }

    fn parse_budget(&mut self) -> io::Result<BudgetState> {
        self.expect_byte(b'{')?;
        let mut limit = None;
        let mut holders = None;
        self.skip_ws();
        if self.peek() != Some(b'}') {
            loop {
                let key = self.parse_string()?;
                self.expect_byte(b':')?;
                match key.as_str() {
                    "limit" => {
                        if limit.replace(self.parse_usize()?).is_some() {
                            return Err(invalid_json("duplicate limit field"));
                        }
                    }
                    "holders" => {
                        if holders.replace(self.parse_holders()?).is_some() {
                            return Err(invalid_json("duplicate holders field"));
                        }
                    }
                    _ => return Err(invalid_json("unknown top-level field in process budget")),
                }
                self.skip_ws();
                match self.peek() {
                    Some(b',') => self.pos += 1,
                    Some(b'}') => break,
                    _ => return Err(invalid_json("expected ',' or '}' in process budget")),
                }
            }
        }
        self.expect_byte(b'}')?;
        Ok(BudgetState {
            limit: limit.ok_or_else(|| invalid_json("missing limit field"))?,
            holders: holders.ok_or_else(|| invalid_json("missing holders field"))?,
        })
    }

    fn parse_holders(&mut self) -> io::Result<BTreeMap<String, HolderEntry>> {
        self.expect_byte(b'{')?;
        let mut holders = BTreeMap::new();
        self.skip_ws();
        if self.peek() != Some(b'}') {
            loop {
                let id = self.parse_string()?;
                self.expect_byte(b':')?;
                let entry = self.parse_holder_entry()?;
                if holders.insert(id, entry).is_some() {
                    return Err(invalid_json("duplicate holder id in process budget"));
                }
                self.skip_ws();
                match self.peek() {
                    Some(b',') => self.pos += 1,
                    Some(b'}') => break,
                    _ => return Err(invalid_json("expected ',' or '}' in holders map")),
                }
            }
        }
        self.expect_byte(b'}')?;
        Ok(holders)
    }

    fn parse_holder_entry(&mut self) -> io::Result<HolderEntry> {
        self.expect_byte(b'{')?;
        let mut holder_id = None;
        let mut pid = None;
        let mut resident = None;
        let mut starting = None;
        let mut exiting = None;
        let mut reserved = None;
        self.skip_ws();
        if self.peek() != Some(b'}') {
            loop {
                let key = self.parse_string()?;
                self.expect_byte(b':')?;
                match key.as_str() {
                    "holder_id" => {
                        if holder_id.replace(self.parse_string()?).is_some() {
                            return Err(invalid_json("duplicate holder_id field"));
                        }
                    }
                    "pid" => {
                        if pid.replace(self.parse_u32()?).is_some() {
                            return Err(invalid_json("duplicate pid field"));
                        }
                    }
                    "resident" => {
                        if resident.replace(self.parse_usize()?).is_some() {
                            return Err(invalid_json("duplicate resident field"));
                        }
                    }
                    "starting" => {
                        if starting.replace(self.parse_usize()?).is_some() {
                            return Err(invalid_json("duplicate starting field"));
                        }
                    }
                    "exiting" => {
                        if exiting.replace(self.parse_usize()?).is_some() {
                            return Err(invalid_json("duplicate exiting field"));
                        }
                    }
                    "reserved" => {
                        if reserved.replace(self.parse_usize()?).is_some() {
                            return Err(invalid_json("duplicate reserved field"));
                        }
                    }
                    _ => return Err(invalid_json("unknown field in holder entry")),
                }
                self.skip_ws();
                match self.peek() {
                    Some(b',') => self.pos += 1,
                    Some(b'}') => break,
                    _ => return Err(invalid_json("expected ',' or '}' in holder entry")),
                }
            }
        }
        self.expect_byte(b'}')?;
        Ok(HolderEntry {
            holder_id: holder_id.ok_or_else(|| invalid_json("missing holder_id field"))?,
            pid: pid.ok_or_else(|| invalid_json("missing pid field"))?,
            counts: HolderCounts {
                resident: resident.ok_or_else(|| invalid_json("missing resident field"))?,
                starting: starting.ok_or_else(|| invalid_json("missing starting field"))?,
                exiting: exiting.ok_or_else(|| invalid_json("missing exiting field"))?,
                reserved: reserved.ok_or_else(|| invalid_json("missing reserved field"))?,
            },
        })
    }

    fn parse_u64(&mut self) -> io::Result<u64> {
        self.skip_ws();
        let start = self.pos;
        match self.peek() {
            Some(b'0') => {
                self.pos += 1;
                if self.peek().is_some_and(|b| b.is_ascii_digit()) {
                    return Err(invalid_json("leading zeros are invalid in JSON numbers"));
                }
                return Ok(0);
            }
            Some(b'1'..=b'9') => {
                while self.peek().is_some_and(|b| b.is_ascii_digit()) {
                    self.pos += 1;
                }
            }
            _ => return Err(invalid_json("expected unsigned integer")),
        }
        let slice = std::str::from_utf8(&self.bytes[start..self.pos])
            .map_err(|_| invalid_json("invalid integer"))?;
        slice
            .parse::<u64>()
            .map_err(|_| invalid_json("integer overflow in process budget JSON"))
    }

    fn parse_usize(&mut self) -> io::Result<usize> {
        usize::try_from(self.parse_u64()?)
            .map_err(|_| invalid_json("usize overflow in process budget JSON"))
    }

    fn parse_u32(&mut self) -> io::Result<u32> {
        u32::try_from(self.parse_u64()?)
            .map_err(|_| invalid_json("u32 overflow in process budget JSON"))
    }

    fn parse_hex4(&mut self) -> io::Result<u16> {
        if self.pos + 4 > self.bytes.len() {
            return Err(invalid_json("truncated \\u escape"));
        }
        let hex = std::str::from_utf8(&self.bytes[self.pos..self.pos + 4])
            .map_err(|_| invalid_json("invalid \\u escape"))?;
        let value =
            u16::from_str_radix(hex, 16).map_err(|_| invalid_json("invalid hex in \\u escape"))?;
        self.pos += 4;
        Ok(value)
    }

    fn parse_string(&mut self) -> io::Result<String> {
        self.expect_byte(b'"')?;
        let mut out = String::new();
        while let Some(&b) = self.bytes.get(self.pos) {
            match b {
                b'"' => {
                    self.pos += 1;
                    return Ok(out);
                }
                b'\\' => {
                    self.pos += 1;
                    let esc = *self
                        .bytes
                        .get(self.pos)
                        .ok_or_else(|| invalid_json("unterminated escape"))?;
                    self.pos += 1;
                    match esc {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{08}'),
                        b'f' => out.push('\u{0c}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            let unit = self.parse_hex4()?;
                            if (0xD800..=0xDBFF).contains(&unit) {
                                if self.bytes.get(self.pos..self.pos + 2) != Some(b"\\u") {
                                    return Err(invalid_json("unpaired high surrogate"));
                                }
                                self.pos += 2;
                                let low = self.parse_hex4()?;
                                if !(0xDC00..=0xDFFF).contains(&low) {
                                    return Err(invalid_json("invalid low surrogate"));
                                }
                                let code = 0x10000
                                    + (((u32::from(unit) - 0xD800) << 10)
                                        | (u32::from(low) - 0xDC00));
                                let ch = char::from_u32(code)
                                    .ok_or_else(|| invalid_json("invalid unicode scalar"))?;
                                out.push(ch);
                            } else if (0xDC00..=0xDFFF).contains(&unit) {
                                return Err(invalid_json("unpaired low surrogate"));
                            } else {
                                let ch = char::from_u32(u32::from(unit))
                                    .ok_or_else(|| invalid_json("invalid unicode scalar"))?;
                                out.push(ch);
                            }
                        }
                        _ => return Err(invalid_json("unsupported JSON escape")),
                    }
                }
                0x00..=0x1F => return Err(invalid_json("unescaped control character in string")),
                _ => {
                    let rest = std::str::from_utf8(&self.bytes[self.pos..])
                        .map_err(|_| invalid_json("invalid UTF-8 in string"))?;
                    let ch = rest
                        .chars()
                        .next()
                        .ok_or_else(|| invalid_json("unterminated string"))?;
                    out.push(ch);
                    self.pos += ch.len_utf8();
                }
            }
        }
        Err(invalid_json("unterminated JSON string"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn budget_json_round_trips_with_escapes_and_rejects_malformed_input() {
        let mut holders = BTreeMap::new();
        holders.insert(
            "0195823d-1b12-7c90-a555-000000000001".to_owned(),
            HolderEntry {
                holder_id: "host-\"blue\"\\slot\n1".to_owned(),
                pid: 4242,
                counts: HolderCounts {
                    resident: 3,
                    starting: 1,
                    exiting: 2,
                    reserved: 4,
                },
            },
        );
        let original = BudgetState { limit: 64, holders };
        let encoded = encode_budget_json(&original);
        assert_eq!(decode_budget_json(&encoded).unwrap(), original);

        // Pretty-printed JSON with reordered keys is also accepted.
        let pretty = r#"{
            "holders": {
                "inc-1": {
                    "reserved": 2,
                    "exiting": 0,
                    "starting": 1,
                    "resident": 3,
                    "pid": 99,
                    "holder_id": "worker-a"
                }
            },
            "limit": 16
        }"#;
        let parsed = decode_budget_json(pretty).unwrap();
        assert_eq!(parsed.limit, 16);
        assert_eq!(
            parsed.holders["inc-1"],
            HolderEntry {
                holder_id: "worker-a".to_owned(),
                pid: 99,
                counts: HolderCounts {
                    resident: 3,
                    starting: 1,
                    exiting: 0,
                    reserved: 2,
                },
            }
        );

        for bad in [
            "",
            "{}",
            r#"{"limit": 64}"#,
            r#"{"limit": 01, "holders": {}}"#,
            r#"{"limit": 64, "holders": {}} trailing"#,
            r#"{"limit": 64, "holders": {"a": {"pid": 1}}}"#,
            r#"{"limit": 64, "holders": {}, "extra": 1}"#,
        ] {
            assert_eq!(
                decode_budget_json(bad).unwrap_err().kind(),
                io::ErrorKind::InvalidData,
                "input should fail: {bad:?}"
            );
        }
    }

    #[test]
    fn flock_liveness_prunes_dead_incarnation_even_with_identical_live_pid() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = SharedCapacityLedger::open(dir.path(), 4).unwrap();

        // Two holders that both record the SAME PID (e.g. PID 1 in two separate
        // Docker containers with independent PID namespaces):
        // - `live_holder` keeps its exclusive flock open;
        // - `crashed_incarnation` has an unlocked lock file (simulating a crashed
        //   container whose kernel released its flock while our PID is still alive!).
        let live_holder = ledger.register_holder("container-green").unwrap();
        live_holder
            .sync(HolderCounts {
                resident: 1,
                starting: 0,
                exiting: 0,
                reserved: 0,
            })
            .unwrap();

        let crashed_incarnation = generate_incarnation_id();
        let crashed_lock_path = ledger
            .inner
            .holders_dir
            .join(format!("{crashed_incarnation}.lock"));
        let crashed_lock_file = {
            let budget_lock = BudgetLock::acquire(&ledger.inner.lock_path).unwrap();
            let (mut state, _) = load_budget(
                &ledger.inner.budget_path,
                &ledger.inner.holders_dir,
                4,
                &budget_lock,
            )
            .unwrap();
            let lock_file = OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .mode(0o600)
                .open(&crashed_lock_path)
                .unwrap();
            lock_file.try_lock().unwrap();
            state.holders.insert(
                crashed_incarnation.clone(),
                HolderEntry {
                    holder_id: "container-blue".to_owned(),
                    // Deliberately identical to the current live process PID!
                    pid: std::process::id(),
                    counts: HolderCounts {
                        resident: 2,
                        starting: 1,
                        exiting: 0,
                        reserved: 0,
                    },
                },
            );
            write_budget_atomic(&ledger.inner.dir, &ledger.inner.budget_path, &state).unwrap();
            lock_file
        };
        assert!(crashed_lock_path.exists());
        // While both incarnations hold their OS flock, both are counted (1 + 3 = 4).
        let while_locked = ledger.snapshot().unwrap();
        assert_eq!(while_locked.resident, 3);
        assert_eq!(while_locked.starting, 1);

        // Simulate abrupt container exit: kernel closes FD and releases flock,
        // leaving the lock file behind while our PID is still alive!
        crashed_lock_file.unlock().unwrap();
        drop(crashed_lock_file);
        assert!(crashed_lock_path.exists());

        // Pruning uses OS flock (not PID), so the unlocked entry is reclaimed
        // even though its recorded PID is alive, while the locked live holder survives!
        let snap = ledger.snapshot().unwrap();
        assert_eq!(snap.limit, 4);
        assert_eq!(snap.resident, 1);
        assert_eq!(snap.starting, 0);
        assert_eq!(snap.exiting, 0);
        assert_eq!(snap.reserved, 0);
        assert!(!crashed_lock_path.exists());

        // Missing lock file also prunes cleanly.
        let missing_incarnation = generate_incarnation_id();
        {
            let budget_lock = BudgetLock::acquire(&ledger.inner.lock_path).unwrap();
            let (mut state, _) = load_budget(
                &ledger.inner.budget_path,
                &ledger.inner.holders_dir,
                4,
                &budget_lock,
            )
            .unwrap();
            state.holders.insert(
                missing_incarnation,
                HolderEntry {
                    holder_id: "vanished".to_owned(),
                    pid: std::process::id(),
                    counts: HolderCounts {
                        resident: 0,
                        starting: 0,
                        exiting: 0,
                        reserved: 3,
                    },
                },
            );
            write_budget_atomic(&ledger.inner.dir, &ledger.inner.budget_path, &state).unwrap();
        }
        assert_eq!(ledger.snapshot().unwrap().reserved, 0);
        assert_eq!(ledger.snapshot().unwrap().resident, 1);

        // Remaining 3 slots are immediately reservable after reclamation.
        let ext = ledger.reserve_external("worker", 3).unwrap();
        assert_eq!(ledger.snapshot().unwrap().reserved, 3);
        assert!(matches!(
            ledger.reserve_external("overflow", 1),
            Err(Error::Capacity)
        ));
        ext.release().unwrap();
        live_holder.remove().unwrap();
        assert_eq!(ledger.snapshot().unwrap().resident, 0);
        assert_eq!(ledger.snapshot().unwrap().reserved, 0);
    }

    #[test]
    fn external_slot_guards_isolate_same_holder_label_by_incarnation_and_reject_duplicate_live_incarnation()
    {
        let dir = tempfile::tempdir().unwrap();
        let ledger = SharedCapacityLedger::open(dir.path(), 4).unwrap();

        // Two ExternalSlotGuards sharing the exact same logical `holder_id` label
        // receive distinct UUIDv7 incarnation IDs and independent lock files.
        let old_worker = ledger.reserve_external("transfer-worker", 2).unwrap();
        let new_worker = ledger.reserve_external("transfer-worker", 1).unwrap();
        assert_eq!(old_worker.holder_id(), "transfer-worker");
        assert_eq!(new_worker.holder_id(), "transfer-worker");
        assert_ne!(old_worker.incarnation_id(), new_worker.incarnation_id());
        assert_eq!(ledger.snapshot().unwrap().reserved, 3);

        // Reusing a live incarnation_id is strictly rejected without mutating counts.
        assert!(matches!(
            ledger.reserve_external_with_incarnation(
                "transfer-worker",
                new_worker.incarnation_id(),
                1,
            ),
            Err(Error::Invalid(_))
        ));
        assert!(matches!(
            ledger.register_holder_with_incarnation("host-a", new_worker.incarnation_id()),
            Err(Error::Invalid(_))
        ));
        assert_eq!(ledger.snapshot().unwrap().reserved, 3);

        // Dropping the old worker guard frees ONLY its 2 slots and never touches
        // the replacement worker's 1 reserved slot.
        let old_lock_path = ledger
            .inner
            .holders_dir
            .join(format!("{}.lock", old_worker.incarnation_id()));
        let new_lock_path = ledger
            .inner
            .holders_dir
            .join(format!("{}.lock", new_worker.incarnation_id()));
        assert!(old_lock_path.exists());
        assert!(new_lock_path.exists());

        drop(old_worker);
        assert!(!old_lock_path.exists());
        assert!(new_lock_path.exists());
        assert_eq!(ledger.snapshot().unwrap().reserved, 1);

        new_worker.release().unwrap();
        assert!(!new_lock_path.exists());
        assert_eq!(ledger.snapshot().unwrap().reserved, 0);
    }
}
