use crate::{
    CacheCoverage, CacheError, CacheLimits, CacheResult, CancellationToken, ExactEviction, Manifest,
};
use std::{
    collections::{BTreeMap, HashMap},
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, Weak,
        atomic::{AtomicUsize, Ordering},
    },
};
use weft_core::files::CHUNK_SIZE;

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

/// Access only on a blocking worker. The root lock excludes other instances/processes.
/// The map is bounded by limits.blocks; opening reads record headers, never object payloads.
pub(crate) struct Disk {
    root: PathBuf,
    lock: Option<File>,
    records: BTreeMap<Key, Record>,
    pins: HashMap<String, Weak<PinEntry>>,
    limits: CacheLimits,
    pub bytes: u64,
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
            if !["format", "cache.lock", "blocks"]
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
        match lock.try_lock() {
            Ok(()) => {}
            Err(fs::TryLockError::WouldBlock) => return Err(CacheError::Busy),
            Err(fs::TryLockError::Error(error)) => return Err(error.into()),
        }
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
            if root.join("blocks").try_exists()? {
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
        let mut disk = Self {
            root,
            lock: Some(lock),
            records: BTreeMap::new(),
            pins: HashMap::new(),
            limits,
            bytes: 0,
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
            if disk.records.len() == limits.blocks {
                return Err(CacheError::Busy);
            }
            let mut file = File::open(entry.path())?;
            let record = read_header(&mut file, &key)?;
            disk.check_identity(&record.manifest)?;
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

    pub fn read(&mut self, manifest: &Manifest, index: u64) -> CacheResult<Option<Vec<u8>>> {
        self.check_identity(manifest)?;
        let key = (manifest.hash.clone(), index);
        if !self.records.contains_key(&key) {
            return Ok(None);
        }
        let mut file = File::open(self.path(&key, "block"))?;
        let header = read_header(&mut file, &key)?;
        let record = self.records.get(&key).ok_or(CacheError::Worker)?;
        if header.manifest != *manifest || header.digest != record.digest {
            return Err(CacheError::Integrity("cached header changed"));
        }
        let mut bytes = vec![0; record.len];
        file.read_exact(&mut bytes)?;
        if blake3::hash(&bytes).as_bytes() != &record.digest {
            return Err(CacheError::Integrity("cached chunk hash"));
        }
        self.clock = self.clock.saturating_add(1);
        self.records
            .get_mut(&key)
            .ok_or(CacheError::Worker)?
            .touched = self.clock;
        Ok(Some(bytes))
    }

    pub fn insert(
        &mut self,
        manifest: &Manifest,
        index: u64,
        digest: [u8; 32],
        bytes: &[u8],
        stop: &CancellationToken,
    ) -> CacheResult<()> {
        self.check_identity(manifest)?;
        if bytes.len() != manifest.chunk_len(index)? || blake3::hash(bytes).as_bytes() != &digest {
            return Err(CacheError::Integrity("chunk before cache publication"));
        }
        let key = (manifest.hash.clone(), index);
        if self.records.contains_key(&key) {
            return Ok(());
        }
        let cost = HEADER + bytes.len() as u64;
        while self.bytes.saturating_add(cost) > self.limits.disk_bytes
            || self.records.len() >= self.limits.blocks
        {
            if self.evict_one()? == 0 {
                return Err(CacheError::Busy);
            }
        }
        if stop.is_cancelled() {
            return Err(CacheError::Cancelled);
        }
        let pending = self.path(&key, "pending");
        let target = self.path(&key, "block");
        if regular_or_missing(&target)? || regular_or_missing(&pending)? {
            return Err(CacheError::Integrity("unindexed cache record"));
        }
        // Reserve before any write. Failed cleanup remains charged until a clean reopen.
        self.bytes += cost;
        let mut published = false;
        let result = (|| {
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&pending)?;
            file.write_all(BLOCK)?;
            file.write_all(manifest.hash.as_bytes())?;
            file.write_all(&manifest.size.to_le_bytes())?;
            file.write_all(&index.to_le_bytes())?;
            file.write_all(&digest)?;
            file.write_all(bytes)?;
            file.sync_all()?;
            if stop.is_cancelled() {
                return Err(CacheError::Cancelled);
            }
            // Exclusive cache root + one worker per key makes this no-overwrite by construction.
            fs::rename(&pending, &target)?;
            published = true;
            File::open(self.root.join("blocks"))?.sync_all()?;
            Ok(())
        })();
        match result {
            Ok(()) => {
                self.clock = self.clock.saturating_add(1);
                self.records.insert(
                    key,
                    Record {
                        manifest: manifest.clone(),
                        digest,
                        len: bytes.len(),
                        touched: self.clock,
                    },
                );
                Ok(())
            }
            Err(error) => {
                let path = if published { &target } else { &pending };
                let cleanup = match fs::remove_file(path) {
                    Ok(()) => File::open(self.root.join("blocks")).and_then(|file| file.sync_all()),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
                    Err(e) => Err(e),
                };
                if cleanup.is_ok() {
                    self.bytes -= cost;
                }
                if !error.retained() {
                    // A cancellation flag is not permission to hide a failed unlink/fsync.
                    cleanup?;
                }
                Err(error)
            }
        }
    }

    pub fn evict(&mut self, target: u64) -> CacheResult<u64> {
        let mut removed = 0;
        while removed < target {
            let cost = self.evict_one()?;
            if cost == 0 {
                break;
            }
            removed += cost;
        }
        Ok(removed)
    }

    pub fn evict_exact(&mut self, manifest: &Manifest, limit: u32) -> CacheResult<ExactEviction> {
        self.check_identity(manifest)?;
        if self
            .pins
            .get(&manifest.hash)
            .and_then(Weak::upgrade)
            .is_some_and(|pin| pin.count.load(Ordering::Acquire) != 0)
        {
            return Err(CacheError::Busy);
        }
        let mut keys: Vec<_> = self
            .records
            .range((manifest.hash.clone(), 0)..=(manifest.hash.clone(), u64::MAX))
            .take(limit as usize + 1)
            .map(|(key, _)| key.clone())
            .collect();
        let more = keys.len() > limit as usize;
        keys.truncate(limit as usize);
        let mut result = ExactEviction {
            more,
            ..Default::default()
        };
        let verified = keys
            .iter()
            .map(|key| {
                let path = self.path(key, "block");
                let stat = fs::symlink_metadata(&path)?;
                let record = self.records.get(key).ok_or(CacheError::Worker)?;
                let bytes = HEADER + record.len as u64;
                if !stat.is_file() || stat.len() != bytes {
                    return Err(CacheError::Integrity("cache record identity changed"));
                }
                let header = read_header(&mut File::open(&path)?, key)?;
                if header.manifest != record.manifest
                    || header.digest != record.digest
                    || header.len != record.len
                {
                    return Err(CacheError::Integrity("cache record header changed"));
                }
                Ok((path, bytes))
            })
            .collect::<CacheResult<Vec<_>>>()?;
        for (key, (path, bytes)) in keys.iter().zip(verified) {
            fs::remove_file(path)?;
            self.records.remove(key);
            self.bytes -= bytes;
            result.bytes += bytes;
            result.blocks += 1;
        }
        File::open(self.root.join("blocks"))?.sync_all()?;
        Ok(result)
    }

    fn evict_one(&mut self) -> CacheResult<u64> {
        let key = self
            .records
            .iter()
            .filter(|((hash, _), _)| {
                self.pins
                    .get(hash)
                    .and_then(Weak::upgrade)
                    .is_none_or(|pin| pin.count.load(Ordering::Acquire) == 0)
            })
            .min_by_key(|(_, record)| record.touched)
            .map(|(key, _)| key.clone());
        let Some(key) = key else {
            return Ok(0);
        };
        fs::remove_file(self.path(&key, "block"))?;
        let record = self.records.remove(&key).ok_or(CacheError::Worker)?;
        let cost = HEADER + record.len as u64;
        self.bytes -= cost;
        File::open(self.root.join("blocks"))?.sync_all()?;
        Ok(cost)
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
