pub(crate) mod eviction;

use crate::{
    CacheCoverage, CacheError, CacheLimits, CacheResult, CancellationToken, Manifest,
    lifetime::lock,
};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex, MutexGuard, Weak,
        atomic::{AtomicUsize, Ordering},
    },
};
use weft_core::files::{CHUNK_SIZE, FileLock};

const FORMAT: &[u8; 8] = b"WEFTRC01";
const BLOCK: &[u8; 8] = b"WFCBLK01";
const HEADER: u64 = 120;
pub(crate) type Key = (String, u64);

pub(crate) struct PinEntry {
    pub manifest: Manifest,
    pub count: AtomicUsize,
}

struct Record {
    manifest: Manifest,
    digest: [u8; 32],
    len: usize,
    touched: u64,
}

struct DetachedVictim {
    key: Key,
    record: Record,
    path: PathBuf,
    cost: u64,
}

#[cfg(test)]
type WriteHook = Arc<dyn Fn(&Key) + Send + Sync>;

/// Synchronizes the bounded in-memory block index while executing blocking file I/O
/// (reads, hashing, staging writes, atomic renames, and evictions) outside the mutex.
pub(crate) struct DiskCache {
    inner: Mutex<Disk>,
    changed: Condvar,
    #[cfg(test)]
    write_hook: Mutex<Option<WriteHook>>,
}

impl DiskCache {
    pub fn open(root: &Path, limits: CacheLimits) -> CacheResult<Self> {
        Ok(Self {
            inner: Mutex::new(Disk::open(root, limits)?),
            changed: Condvar::new(),
            #[cfg(test)]
            write_hook: Mutex::new(None),
        })
    }

    pub fn lock(&self) -> MutexGuard<'_, Disk> {
        lock(&self.inner)
    }

    fn wait<'a>(&self, guard: MutexGuard<'a, Disk>) -> MutexGuard<'a, Disk> {
        self.changed
            .wait(guard)
            .unwrap_or_else(|poison| poison.into_inner())
    }

    pub fn read(
        &self,
        manifest: &Manifest,
        index: u64,
        on_stats: impl Fn(u64, usize),
    ) -> CacheResult<Option<Vec<u8>>> {
        let key = (manifest.hash.clone(), index);
        let (path, digest, len) = {
            let mut disk = lock(&self.inner);
            disk.check_identity(manifest)?;
            let Some(record) = disk.records.get(&key) else {
                return Ok(None);
            };
            let path = disk.path(&key, "block");
            let digest = record.digest;
            let len = record.len;
            *disk.active_reads.entry(key.clone()).or_insert(0) += 1;
            (path, digest, len)
        };
        struct ReadGuard<'a> {
            cache: &'a DiskCache,
            key: Key,
            succeeded: bool,
            released: bool,
        }
        impl ReadGuard<'_> {
            fn release(&mut self) {
                if self.released {
                    return;
                }
                self.released = true;
                let mut disk = lock(&self.cache.inner);
                if let Some(count) = disk.active_reads.get_mut(&self.key) {
                    if *count <= 1 {
                        disk.active_reads.remove(&self.key);
                    } else {
                        *count -= 1;
                    }
                }
                if self.succeeded {
                    disk.clock = disk.clock.saturating_add(1);
                    let clock = disk.clock;
                    if let Some(record) = disk.records.get_mut(&self.key) {
                        record.touched = clock;
                    }
                }
                self.cache.changed.notify_all();
            }
        }
        impl Drop for ReadGuard<'_> {
            fn drop(&mut self) {
                self.release();
            }
        }
        let mut guard = ReadGuard {
            cache: self,
            key: key.clone(),
            succeeded: false,
            released: false,
        };
        let read_result = (|| {
            let mut file = File::open(&path)?;
            let header = read_header(&mut file, &key)?;
            if header.manifest != *manifest || header.digest != digest {
                return Err(CacheError::Integrity("cached header changed"));
            }
            let mut bytes = vec![0; len];
            file.read_exact(&mut bytes)?;
            if blake3::hash(&bytes).as_bytes() != &digest {
                return Err(CacheError::Integrity("cached chunk hash"));
            }
            Ok(bytes)
        })();
        match read_result {
            Ok(bytes) => {
                guard.succeeded = true;
                Ok(Some(bytes))
            }
            Err(error) if is_recoverable_block_error(&error) => {
                // Without per-block fsync, power loss can leave a torn rebuildable block.
                // Remove it from the index and disk, then fall back to a cache miss.
                guard.release();
                let victim = {
                    let mut disk = lock(&self.inner);
                    let victim = disk.detach_key(&key, digest);
                    if victim.is_some() {
                        on_stats(disk.bytes, disk.blocks());
                    }
                    victim
                };
                if let Some(victim) = victim {
                    let unlink = fs::remove_file(&victim.path);
                    let mut disk = lock(&self.inner);
                    let finish = disk.finish_detached_eviction(victim, unlink);
                    on_stats(disk.bytes, disk.blocks());
                    self.changed.notify_all();
                    finish?;
                }
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    pub fn insert(
        &self,
        manifest: &Manifest,
        index: u64,
        digest: [u8; 32],
        bytes: &[u8],
        stop: &CancellationToken,
        on_stats: impl Fn(u64, usize),
    ) -> CacheResult<()> {
        manifest.validate()?;
        if bytes.len() != manifest.chunk_len(index)? || blake3::hash(bytes).as_bytes() != &digest {
            return Err(CacheError::Integrity("chunk before cache publication"));
        }
        if stop.is_cancelled() {
            return Err(CacheError::Cancelled);
        }
        let key = (manifest.hash.clone(), index);
        let cost = HEADER + bytes.len() as u64;
        let (pending, target) = loop {
            enum Step {
                Done,
                Evict(DetachedVictim),
                Write { pending: PathBuf, target: PathBuf },
            }
            let step = {
                let mut disk = lock(&self.inner);
                loop {
                    if stop.is_cancelled() {
                        return Err(CacheError::Cancelled);
                    }
                    disk.check_identity(manifest)?;
                    if disk.records.contains_key(&key) {
                        break Step::Done;
                    }
                    if disk.in_flight_writes.contains_key(&key)
                        || disk.in_flight_evictions.contains(&key)
                    {
                        disk = self.wait(disk);
                        continue;
                    }
                    if disk.bytes.saturating_add(cost) > disk.limits.disk_bytes
                        || disk.records.len() + disk.retiring + disk.in_flight_writes.len()
                            >= disk.limits.blocks
                    {
                        if let Some(victim) = disk.detach_eviction_victim() {
                            on_stats(disk.bytes, disk.blocks());
                            break Step::Evict(victim);
                        }
                        if !disk.in_flight_evictions.is_empty() {
                            disk = self.wait(disk);
                            continue;
                        }
                        return Err(CacheError::Busy);
                    }
                    let pending = disk.path(&key, "pending");
                    let target = disk.path(&key, "block");
                    // Reserve before any write. Failed cleanup remains charged until a clean reopen.
                    disk.bytes += cost;
                    disk.in_flight_writes.insert(key.clone(), manifest.clone());
                    on_stats(disk.bytes, disk.blocks());
                    break Step::Write { pending, target };
                }
            };
            match step {
                Step::Done => return Ok(()),
                Step::Evict(victim) => {
                    let unlink = fs::remove_file(&victim.path);
                    let mut disk = lock(&self.inner);
                    let result = disk.finish_detached_eviction(victim, unlink);
                    on_stats(disk.bytes, disk.blocks());
                    self.changed.notify_all();
                    result?;
                }
                Step::Write { pending, target } => break (pending, target),
            }
        };

        let mut published = false;
        let write_result = (|| {
            if regular_or_missing(&target)? || regular_or_missing(&pending)? {
                return Err(CacheError::Integrity("unindexed cache record"));
            }
            #[cfg(test)]
            if let Some(hook) = lock(&self.write_hook).clone() {
                hook(&key);
            }
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&pending)?;
            let mut header = [0u8; HEADER as usize];
            header[..8].copy_from_slice(BLOCK);
            header[8..72].copy_from_slice(manifest.hash.as_bytes());
            header[72..80].copy_from_slice(&manifest.size.to_le_bytes());
            header[80..88].copy_from_slice(&index.to_le_bytes());
            header[88..120].copy_from_slice(&digest);
            file.write_all(&header)?;
            file.write_all(bytes)?;
            drop(file);
            if stop.is_cancelled() {
                return Err(CacheError::Cancelled);
            }
            // Rebuildable cache blocks rely on atomic rename + read-time BLAKE3 verification
            // rather than per-block fsyncs.
            fs::rename(&pending, &target)?;
            published = true;
            Ok(())
        })();

        let cleanup = match &write_result {
            Ok(()) => Ok(()),
            Err(_) => {
                let path = if published { &target } else { &pending };
                match fs::remove_file(path) {
                    Ok(()) => Ok(()),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
                    Err(e) => Err(e),
                }
            }
        };

        let mut disk = lock(&self.inner);
        disk.in_flight_writes.remove(&key);
        let final_result = match write_result {
            Ok(()) => {
                disk.clock = disk.clock.saturating_add(1);
                let clock = disk.clock;
                disk.records.insert(
                    key,
                    Record {
                        manifest: manifest.clone(),
                        digest,
                        len: bytes.len(),
                        touched: clock,
                    },
                );
                Ok(())
            }
            Err(error) => {
                if cleanup.is_ok() {
                    disk.bytes -= cost;
                }
                if !error.retained()
                    && let Err(io_error) = cleanup
                {
                    // A cancellation flag is not permission to hide a failed unlink.
                    Err(CacheError::from(io_error))
                } else {
                    Err(error)
                }
            }
        };
        on_stats(disk.bytes, disk.blocks());
        self.changed.notify_all();
        final_result
    }

    pub fn evict(&self, target: u64, on_stats: impl Fn(u64, usize)) -> CacheResult<u64> {
        let mut removed = 0;
        while removed < target {
            let victim = {
                let mut disk = lock(&self.inner);
                let victim = disk.detach_eviction_victim();
                if victim.is_some() {
                    on_stats(disk.bytes, disk.blocks());
                }
                victim
            };
            let Some(victim) = victim else {
                break;
            };
            let unlink = fs::remove_file(&victim.path);
            let mut disk = lock(&self.inner);
            let result = disk.finish_detached_eviction(victim, unlink);
            on_stats(disk.bytes, disk.blocks());
            self.changed.notify_all();
            removed += result?;
        }
        Ok(removed)
    }

    #[cfg(test)]
    fn set_write_hook(&self, hook: Option<WriteHook>) {
        *lock(&self.write_hook) = hook;
    }
}

/// Access only on a blocking worker. The root lock excludes other instances/processes.
/// The map is bounded by limits.blocks; opening reads record headers, never object payloads.
pub(crate) struct Disk {
    root: PathBuf,
    lock: Option<FileLock>,
    records: BTreeMap<Key, Record>,
    pins: HashMap<String, Weak<PinEntry>>,
    active_reads: HashMap<Key, usize>,
    in_flight_writes: HashMap<Key, Manifest>,
    in_flight_evictions: HashSet<Key>,
    limits: CacheLimits,
    pub bytes: u64,
    retiring: usize,
    clock: u64,
}

impl Disk {
    pub fn open(root: &Path, limits: CacheLimits) -> CacheResult<Self> {
        limits.validate()?;
        fs::create_dir_all(root)?;
        regular_directory(root)?;
        let root = fs::canonicalize(root)?;
        for entry in fs::read_dir(&root)? {
            let entry = entry?;
            if !["format", "cache.lock", "blocks", eviction::DIR]
                .iter()
                .any(|v| entry.file_name() == *v)
            {
                return Err(CacheError::Invalid("cache root contains foreign data"));
            }
        }
        regular_or_missing(&root.join("cache.lock"))?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(root.join("cache.lock"))?;
        let lock = match FileLock::try_exclusive(lock) {
            Ok(lock) => lock,
            Err(fs::TryLockError::WouldBlock) => return Err(CacheError::Busy),
            Err(fs::TryLockError::Error(error)) => return Err(error.into()),
        };
        let format = root.join("format");
        if regular_or_missing(&format)? {
            let mut file = File::open(&format)?;
            let mut header = [0; 8];
            if file.metadata()?.len() != 8 {
                return Err(CacheError::Invalid("cache format"));
            }
            file.read_exact(&mut header)?;
            if &header != FORMAT {
                return Err(CacheError::Invalid("cache format"));
            }
        } else {
            if root.join("blocks").try_exists()? || root.join(eviction::DIR).try_exists()? {
                return Err(CacheError::Invalid("unversioned cache directory"));
            }
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&format)?;
            file.write_all(FORMAT)?;
            file.sync_all()?;
        }
        let blocks = root.join("blocks");
        if !blocks.try_exists()? {
            fs::create_dir(&blocks)?;
        }
        regular_directory(&blocks)?;
        File::open(&root)?.sync_all()?;
        if let Some(parent) = root.parent() {
            File::open(parent)?.sync_all()?;
        }
        eviction::recover(&root, &blocks)?;
        let mut disk = Self {
            root,
            lock: Some(lock),
            records: BTreeMap::new(),
            pins: HashMap::new(),
            active_reads: HashMap::new(),
            in_flight_writes: HashMap::new(),
            in_flight_evictions: HashSet::new(),
            limits,
            bytes: 0,
            retiring: 0,
            clock: 0,
        };
        let mut pending = 0;
        for entry in fs::read_dir(&blocks)? {
            let entry = entry?;
            if !entry.file_type()?.is_file() {
                return Err(CacheError::Invalid("cache record type"));
            }
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| CacheError::Invalid("cache name"))?;
            if let Some(stem) = name.strip_suffix(".pending") {
                parse_key(stem)?;
                pending += 1;
                if pending > crate::MAX_IN_FLIGHT {
                    return Err(CacheError::Invalid("cache staging count"));
                }
                // Only this version's private staging files are rebuildable; foreign names fail.
                fs::remove_file(entry.path())?;
                continue;
            }
            let key = parse_key(
                name.strip_suffix(".block")
                    .ok_or(CacheError::Invalid("cache record name"))?,
            )?;
            let path = entry.path();
            let mut file = File::open(&path)?;
            let record = match read_header(&mut file, &key) {
                Ok(record) => record,
                Err(error) if is_recoverable_block_error(&error) => {
                    // Interrupted non-fsynced publications can leave short/corrupt `.block`
                    // files; remove them cleanly on reopen while keeping foreign names fatal.
                    drop(file);
                    fs::remove_file(&path)?;
                    continue;
                }
                Err(error) => return Err(error),
            };
            if disk.check_identity(&record.manifest).is_err() {
                drop(file);
                fs::remove_file(&path)?;
                continue;
            }
            if disk.records.len() == limits.blocks {
                return Err(CacheError::Busy);
            }
            disk.bytes = disk
                .bytes
                .checked_add(HEADER + record.len as u64)
                .ok_or(CacheError::Busy)?;
            if disk.bytes > limits.disk_bytes {
                return Err(CacheError::Busy);
            }
            disk.records.insert(key, record);
        }
        File::open(&blocks)?.sync_all()?;
        Ok(disk)
    }

    fn check_identity(&self, manifest: &Manifest) -> CacheResult<()> {
        manifest.validate()?;
        if self
            .records
            .range((manifest.hash.clone(), 0)..=(manifest.hash.clone(), u64::MAX))
            .next()
            .is_some_and(|(_, record)| record.manifest != *manifest)
            || self
                .in_flight_writes
                .iter()
                .any(|((hash, _), writing)| hash == &manifest.hash && writing != manifest)
        {
            return Err(CacheError::Integrity("cache hash/size identity"));
        }
        Ok(())
    }

    pub fn pin_entry(&mut self, manifest: &Manifest) -> CacheResult<Arc<PinEntry>> {
        self.check_identity(manifest)?;
        self.pins.retain(|_, pin| pin.strong_count() != 0);
        if let Some(pin) = self.pins.get(&manifest.hash).and_then(Weak::upgrade) {
            if pin.manifest != *manifest {
                return Err(CacheError::Integrity("pinned size changed"));
            }
            return Ok(pin);
        }
        let pin = Arc::new(PinEntry {
            manifest: manifest.clone(),
            count: AtomicUsize::new(0),
        });
        self.pins
            .insert(manifest.hash.clone(), Arc::downgrade(&pin));
        Ok(pin)
    }

    pub fn coverage(&self, manifest: &Manifest) -> CacheResult<CacheCoverage> {
        self.check_identity(manifest)?;
        let mut result = CacheCoverage::default();
        let mut next = 0;
        for ((_, index), record) in self
            .records
            .range((manifest.hash.clone(), 0)..=(manifest.hash.clone(), u64::MAX))
        {
            result.cached_bytes += record.len as u64;
            result.cached_blocks += 1;
            if *index == next {
                result.contiguous_bytes += record.len as u64;
                next += 1;
            }
        }
        result.all_blocks_cached = result.cached_bytes == manifest.size;
        Ok(result)
    }

    pub fn blocks(&self) -> usize {
        self.records.len()
    }

    fn detach_eviction_victim(&mut self) -> Option<DetachedVictim> {
        let key = self
            .records
            .iter()
            .filter(|(key @ (hash, _), _)| {
                !self.active_reads.contains_key(*key)
                    && self
                        .pins
                        .get(hash)
                        .and_then(Weak::upgrade)
                        .is_none_or(|pin| pin.count.load(Ordering::Acquire) == 0)
            })
            .min_by_key(|(_, record)| record.touched)
            .map(|(key, _)| key.clone())?;
        let record = self.records.remove(&key)?;
        let path = self.path(&key, "block");
        let cost = HEADER + record.len as u64;
        self.retiring += 1;
        self.in_flight_evictions.insert(key.clone());
        Some(DetachedVictim {
            key,
            record,
            path,
            cost,
        })
    }

    fn detach_key(&mut self, key: &Key, expected_digest: [u8; 32]) -> Option<DetachedVictim> {
        if self
            .records
            .get(key)
            .is_none_or(|record| record.digest != expected_digest)
        {
            return None;
        }
        let record = self.records.remove(key)?;
        let path = self.path(key, "block");
        let cost = HEADER + record.len as u64;
        self.retiring += 1;
        self.in_flight_evictions.insert(key.clone());
        Some(DetachedVictim {
            key: key.clone(),
            record,
            path,
            cost,
        })
    }

    fn finish_detached_eviction(
        &mut self,
        victim: DetachedVictim,
        unlink: std::io::Result<()>,
    ) -> CacheResult<u64> {
        self.in_flight_evictions.remove(&victim.key);
        self.retiring -= 1;
        match unlink {
            Ok(()) => {
                self.bytes -= victim.cost;
                Ok(victim.cost)
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                self.bytes -= victim.cost;
                Ok(victim.cost)
            }
            Err(error) => {
                // Keep the still-present file indexed and evictable once permissions recover.
                self.records.insert(victim.key, victim.record);
                Err(error.into())
            }
        }
    }

    fn path(&self, key: &Key, suffix: &str) -> PathBuf {
        self.root
            .join("blocks")
            .join(format!("{}-{:016x}.{suffix}", key.0, key.1))
    }

    pub fn close(&mut self) -> CacheResult<()> {
        let result = File::open(self.root.join("blocks")).and_then(|file| file.sync_all());
        self.lock.take();
        result.map_err(Into::into)
    }
}

fn is_recoverable_block_error(error: &CacheError) -> bool {
    match error {
        CacheError::Integrity(_) | CacheError::Invalid(_) => true,
        CacheError::Io(io) => matches!(
            io.kind(),
            std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::NotFound
        ),
        _ => false,
    }
}

fn parse_key(stem: &str) -> CacheResult<Key> {
    if stem.len() != 81 || stem.as_bytes()[64] != b'-' {
        return Err(CacheError::Invalid("cache record name"));
    }
    if !stem
        .bytes()
        .enumerate()
        .all(|(i, b)| i == 64 || b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(CacheError::Invalid("cache record name"));
    }
    let (hash, index) = (&stem[..64], &stem[65..]);
    Ok((
        hash.to_owned(),
        u64::from_str_radix(index, 16).map_err(|_| CacheError::Invalid("cache block index"))?,
    ))
}

fn read_header(file: &mut File, key: &Key) -> CacheResult<Record> {
    let mut header = [0; HEADER as usize];
    file.read_exact(&mut header)?;
    if &header[..8] != BLOCK || &header[8..72] != key.0.as_bytes() {
        return Err(CacheError::Integrity("cached format or identity"));
    }
    let size = u64::from_le_bytes(header[72..80].try_into().map_err(|_| CacheError::Worker)?);
    let index = u64::from_le_bytes(header[80..88].try_into().map_err(|_| CacheError::Worker)?);
    let manifest = Manifest {
        hash: key.0.clone(),
        size,
    };
    manifest.validate()?;
    let len = manifest.chunk_len(index)?;
    if index != key.1 || len > CHUNK_SIZE || file.metadata()?.len() != HEADER + len as u64 {
        return Err(CacheError::Integrity("cached block bounds"));
    }
    let digest = header[88..120].try_into().map_err(|_| CacheError::Worker)?;
    Ok(Record {
        manifest,
        digest,
        len,
        touched: 0,
    })
}

fn regular_directory(path: &Path) -> CacheResult<()> {
    if !fs::symlink_metadata(path)?.is_dir() {
        return Err(CacheError::Invalid("cache directory type"));
    }
    Ok(())
}

fn regular_or_missing(path: &Path) -> CacheResult<bool> {
    match fs::symlink_metadata(path) {
        Ok(value) if value.is_file() => Ok(true),
        Ok(_) => Err(CacheError::Invalid("cache file type")),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{sync::mpsc, thread, time::Duration};

    type TestBlock = (Vec<u8>, [u8; 32]);

    fn synthetic_manifest(tag: u8, chunks: u64) -> (Manifest, Vec<TestBlock>) {
        let mut blocks = Vec::with_capacity(chunks as usize);
        let mut hasher = blake3::Hasher::new();
        for index in 0..chunks {
            let mut data = vec![tag.wrapping_add(index as u8); CHUNK_SIZE];
            data[0] = tag;
            data[1] = index as u8;
            let digest = *blake3::hash(&data).as_bytes();
            hasher.update(&data);
            blocks.push((data, digest));
        }
        let manifest = Manifest {
            hash: hasher.finalize().to_hex().to_string(),
            size: chunks * CHUNK_SIZE as u64,
        };
        (manifest, blocks)
    }

    #[test]
    fn concurrent_cache_hit_reads_do_not_stall_behind_cache_miss_writes_and_caps_hold() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("cache");
        let block_cost = HEADER + CHUNK_SIZE as u64;
        let limits = CacheLimits {
            disk_bytes: 4 * block_cost,
            blocks: 4,
            ..CacheLimits::default()
        };
        let cache = Arc::new(DiskCache::open(&root, limits).unwrap());
        let (manifest_a, blocks_a) = synthetic_manifest(0x10, 4);
        let (manifest_b, blocks_b) = synthetic_manifest(0x80, 4);

        // Pin manifest_a so its block 0 stays cached while manifest_b triggers evictions.
        let pin_a = cache.lock().pin_entry(&manifest_a).unwrap();
        pin_a.count.fetch_add(1, Ordering::AcqRel);
        let stop = CancellationToken::new();
        cache
            .insert(
                &manifest_a,
                0,
                blocks_a[0].1,
                &blocks_a[0].0,
                &stop,
                |_, _| {},
            )
            .unwrap();
        for idx in 0..3_u64 {
            cache
                .insert(
                    &manifest_b,
                    idx,
                    blocks_b[idx as usize].1,
                    &blocks_b[idx as usize].0,
                    &stop,
                    |_, _| {},
                )
                .unwrap();
        }
        {
            let guard = cache.lock();
            assert_eq!(guard.blocks(), 4);
            assert_eq!(guard.bytes, 4 * block_cost);
        }

        // Pause manifest_b chunk 3 mid-write (after eviction + slot reservation, outside the lock).
        let target_key = (manifest_b.hash.clone(), 3);
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let release_rx = Mutex::new(release_rx);
        cache.set_write_hook(Some(Arc::new(move |key: &Key| {
            if *key == target_key {
                entered_tx.send(()).unwrap();
                release_rx
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap();
            }
        })));

        let writer_cache = cache.clone();
        let writer_manifest = manifest_b.clone();
        let writer_bytes = blocks_b[3].0.clone();
        let writer_digest = blocks_b[3].1;
        let writer = thread::spawn(move || {
            writer_cache
                .insert(
                    &writer_manifest,
                    3,
                    writer_digest,
                    &writer_bytes,
                    &CancellationToken::new(),
                    |_, _| {},
                )
                .unwrap();
        });
        entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        // While the cache-miss write is blocked on disk I/O, concurrent cache-hit reads and
        // metadata queries must complete immediately without blocking on the global Disk mutex.
        let readers: Vec<_> = (0..4)
            .map(|_| {
                let reader_cache = cache.clone();
                let manifest = manifest_a.clone();
                let expected = blocks_a[0].0.clone();
                thread::spawn(move || {
                    let hit = reader_cache.read(&manifest, 0, |_, _| {}).unwrap().unwrap();
                    assert_eq!(hit, expected);
                    let coverage = reader_cache.lock().coverage(&manifest).unwrap();
                    assert_eq!(coverage.cached_blocks, 1);
                })
            })
            .collect();
        for handle in readers {
            handle.join().unwrap();
        }

        release_tx.send(()).unwrap();
        writer.join().unwrap();
        cache.set_write_hook(None);

        // Verify exact block/byte caps and readability of both retained and newly written blocks.
        {
            let guard = cache.lock();
            assert_eq!(guard.blocks(), 4);
            assert_eq!(guard.bytes, 4 * block_cost);
            assert_eq!(
                fs::read_dir(root.join("blocks")).unwrap().count(),
                4,
                "on-disk block count must match exact cap"
            );
        }
        assert_eq!(
            cache.read(&manifest_a, 0, |_, _| {}).unwrap().unwrap(),
            blocks_a[0].0
        );
        assert_eq!(
            cache.read(&manifest_b, 3, |_, _| {}).unwrap().unwrap(),
            blocks_b[3].0
        );
        // Unpin and verify remaining evictions drain to zero cleanly.
        pin_a.count.fetch_sub(1, Ordering::AcqRel);
        let evicted = cache.evict(u64::MAX, |_, _| {}).unwrap();
        assert_eq!(evicted, 4 * block_cost);
        {
            let mut guard = cache.lock();
            assert_eq!(guard.blocks(), 0);
            assert_eq!(guard.bytes, 0);
            guard.close().unwrap();
        }
    }

    #[cfg(unix)]
    #[test]
    fn failed_eviction_unlink_restores_index_so_eviction_and_reinsertion_recover() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("cache");
        let block_cost = HEADER + CHUNK_SIZE as u64;
        let limits = CacheLimits {
            blocks: 1,
            ..CacheLimits::default()
        };
        let cache = DiskCache::open(&root, limits).unwrap();
        let (manifest, blocks) = synthetic_manifest(0x33, 2);
        let stop = CancellationToken::new();
        cache
            .insert(&manifest, 0, blocks[0].1, &blocks[0].0, &stop, |_, _| {})
            .unwrap();

        let blocks_dir = root.join("blocks");
        struct RestorePerms(PathBuf);
        impl Drop for RestorePerms {
            fn drop(&mut self) {
                let _ = fs::set_permissions(&self.0, fs::Permissions::from_mode(0o755));
            }
        }
        fs::set_permissions(&blocks_dir, fs::Permissions::from_mode(0o555)).unwrap();
        let restore = RestorePerms(blocks_dir.clone());

        // Trigger capacity eviction during insert; unlink must fail with PermissionDenied
        // and restore the victim's index entry without leaking `retiring` or `bytes`.
        let err = cache
            .insert(&manifest, 1, blocks[1].1, &blocks[1].0, &stop, |_, _| {})
            .unwrap_err();
        assert!(
            matches!(&err, CacheError::Io(io) if io.kind() == std::io::ErrorKind::PermissionDenied),
            "{err:?}"
        );
        {
            let guard = cache.lock();
            assert_eq!(guard.blocks(), 1);
            assert_eq!(guard.retiring, 0);
            assert_eq!(guard.bytes, block_cost);
        }

        // Restore directory permissions and verify both exact eviction and reinsertion succeed.
        drop(restore);
        let operation = [7; 32];
        let evicted = cache
            .lock()
            .evict_exact(&manifest, operation, 0, 1)
            .unwrap();
        assert_eq!((evicted.blocks, evicted.bytes), (1, block_cost));
        cache.lock().acknowledge_exact(operation, 1).unwrap();
        {
            let guard = cache.lock();
            assert_eq!(guard.blocks(), 0);
            assert_eq!(guard.retiring, 0);
            assert_eq!(guard.bytes, 0);
        }

        cache
            .insert(&manifest, 0, blocks[0].1, &blocks[0].0, &stop, |_, _| {})
            .unwrap();
        cache
            .insert(&manifest, 1, blocks[1].1, &blocks[1].0, &stop, |_, _| {})
            .unwrap();
        assert_eq!(
            cache.read(&manifest, 1, |_, _| {}).unwrap().unwrap(),
            blocks[1].0
        );
        assert!(cache.read(&manifest, 0, |_, _| {}).unwrap().is_none());
        cache.lock().close().unwrap();
    }
}
