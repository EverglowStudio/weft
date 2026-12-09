//! A renamed record belongs to one SQL batch even if its original key is cached again.
use super::{Disk, HEADER, Key, parse_key, read_header, regular_directory, regular_or_missing};
use crate::{CacheError, CacheResult, ExactEviction, Manifest};
use std::{
    collections::BTreeSet,
    fs::{self, File},
    io,
    path::{Path, PathBuf},
    sync::{Weak, atomic::Ordering},
};

pub(crate) const DIR: &str = "evictions";
pub(crate) const MAX_BATCH: u32 = 32;
const SCRATCH: &str = "compact";

struct RemovedBlock {
    path: PathBuf,
    key: Key,
    manifest: Manifest,
    allocation: u64,
    linked: bool,
    staged_bytes: u64,
}

impl Disk {
    pub fn evict_exact(
        &mut self,
        manifest: &Manifest,
        operation: [u8; 32],
        committed_blocks: u64,
        limit: u32,
    ) -> CacheResult<ExactEviction> {
        self.check_identity(manifest)?;
        self.acknowledge_exact(operation, committed_blocks)?;
        if let Some(receipt) = self.replay_exact(manifest, operation, committed_blocks)? {
            return Ok(receipt);
        }
        if self.is_busy(manifest) {
            return Err(CacheError::Busy);
        }

        let scope = operation_path(&self.root, operation);
        let batch = batch_path(&scope, committed_blocks);
        let candidates = self
            .matching(manifest)
            .take(limit as usize)
            .map(|(key, record)| {
                let active = self.path(key, "block");
                let stat = fs::symlink_metadata(&active)?;
                if !stat.is_file() || stat.len() != HEADER + record.len as u64 {
                    return Err(CacheError::Integrity("cache record identity changed"));
                }
                let header = read_header(&mut File::open(&active)?, key)?;
                if header.manifest != record.manifest || header.digest != record.digest {
                    return Err(CacheError::Integrity("cache record header changed"));
                }
                let (allocation, linked) = allocation(&stat);
                let staged = staged_path(&batch, key, manifest.size, allocation, linked);
                Ok((
                    active,
                    RemovedBlock {
                        path: staged,
                        key: key.clone(),
                        manifest: manifest.clone(),
                        allocation,
                        linked,
                        staged_bytes: stat.len(),
                    },
                ))
            })
            .collect::<CacheResult<Vec<_>>>()?;
        if candidates.is_empty() {
            return Ok(ExactEviction::default());
        }
        create_directory(&self.root.join(DIR))?;
        create_directory(&scope)?;
        create_directory(&batch)?;
        let mut removed = Vec::with_capacity(candidates.len());
        for (active, entry) in candidates {
            fs::rename(active, &entry.path)?;
            self.records.remove(&entry.key);
            self.retiring += 1;
            removed.push(entry);
        }
        self.finish_eviction(manifest, &batch, removed)
    }

    pub fn replay_exact(
        &mut self,
        manifest: &Manifest,
        operation: [u8; 32],
        committed_blocks: u64,
    ) -> CacheResult<Option<ExactEviction>> {
        manifest.validate()?;
        let scope = operation_path(&self.root, operation);
        let batch = batch_path(&scope, committed_blocks);
        if !directory_exists(&batch)? {
            return Ok(None);
        }
        let removed = read_batch(&batch)?;
        if removed.is_empty() {
            return Ok(None);
        }
        self.finish_eviction(manifest, &batch, removed).map(Some)
    }

    fn finish_eviction(
        &mut self,
        manifest: &Manifest,
        batch: &Path,
        removed: Vec<RemovedBlock>,
    ) -> CacheResult<ExactEviction> {
        if removed.iter().any(|entry| entry.manifest != *manifest) {
            return Err(CacheError::Integrity("eviction manifest changed"));
        }
        // Persist the detached names before releasing their backing inodes.
        sync(batch)?;
        sync(&self.root.join("blocks"))?;
        let mut result = ExactEviction {
            more: self.is_busy(manifest) || self.matching(manifest).next().is_some(),
            ..Default::default()
        };
        for entry in removed {
            if entry.staged_bytes != 0 {
                compact(batch, &entry.path)?;
                self.retiring -= 1;
                self.bytes -= entry.staged_bytes;
            }
            result.blocks += 1;
            result.bytes += HEADER + manifest.chunk_len(entry.key.1)? as u64;
            if entry.linked {
                result.externally_linked_blocks += 1;
                result.externally_linked_bytes += entry.allocation;
            } else {
                result.allocated_bytes += entry.allocation;
            }
        }
        sync(batch)?;
        Ok(result)
    }

    pub fn acknowledge_exact(&self, operation: [u8; 32], committed_blocks: u64) -> CacheResult<()> {
        let scope = operation_path(&self.root, operation);
        if !directory_exists(&scope)? {
            return Ok(());
        }
        let mut remaining = false;
        for entry in fs::read_dir(&scope)? {
            let (batch, before) = sequence(entry?)?;
            if before >= committed_blocks {
                if fs::read_dir(&batch)?.next().transpose()?.is_some() {
                    remaining = true;
                    continue;
                }
            } else {
                let marks = read_batch(&batch)?;
                if marks.iter().any(|entry| entry.staged_bytes != 0)
                    || marks.len() as u64 > committed_blocks - before
                {
                    return Err(CacheError::Integrity("uncommitted cache eviction"));
                }
                for entry in marks {
                    fs::remove_file(entry.path)?;
                }
            }
            sync(&batch)?;
            fs::remove_dir(batch)?;
        }
        sync(&scope)?;
        if !remaining {
            fs::remove_dir(&scope)?;
            let journals = self.root.join(DIR);
            if fs::read_dir(&journals)?.next().transpose()?.is_none() {
                fs::remove_dir(&journals)?;
                sync(&self.root)?;
            } else {
                sync(&journals)?;
            }
        }
        Ok(())
    }

    fn is_busy(&self, manifest: &Manifest) -> bool {
        self.is_pinned(manifest)
            || self.active_reads.keys().any(|(h, _)| h == &manifest.hash)
            || self
                .in_flight_writes
                .keys()
                .any(|(h, _)| h == &manifest.hash)
            || self
                .in_flight_evictions
                .iter()
                .any(|(h, _)| h == &manifest.hash)
    }

    fn is_pinned(&self, manifest: &Manifest) -> bool {
        self.pins
            .get(&manifest.hash)
            .and_then(Weak::upgrade)
            .is_some_and(|pin| pin.count.load(Ordering::Acquire) != 0)
    }

    fn matching(&self, manifest: &Manifest) -> impl Iterator<Item = (&Key, &super::Record)> {
        self.records
            .range((manifest.hash.clone(), 0)..=(manifest.hash.clone(), u64::MAX))
    }
}

/// Finish compacting already detached bodies before opening readers or admitting new blocks.
pub(super) fn recover(root: &Path, blocks: &Path) -> CacheResult<()> {
    let journals = root.join(DIR);
    if !directory_exists(&journals)? {
        return Ok(());
    }
    for scope in fs::read_dir(journals)? {
        let scope = scope?;
        if !scope.file_type()?.is_dir()
            || blake3::Hash::from_hex(scope.file_name().as_encoded_bytes()).is_err()
        {
            return Err(CacheError::Invalid("cache eviction operation"));
        }
        for entry in fs::read_dir(scope.path())? {
            let (batch, _) = sequence(entry?)?;
            let entries = read_batch(&batch)?;
            if entries.iter().any(|entry| entry.staged_bytes != 0) {
                sync(&batch)?;
                sync(blocks)?;
                for entry in entries.iter().filter(|entry| entry.staged_bytes != 0) {
                    compact(&batch, &entry.path)?;
                }
                sync(&batch)?;
            }
        }
    }
    Ok(())
}

fn read_batch(batch: &Path) -> CacheResult<Vec<RemovedBlock>> {
    regular_directory(batch)?;
    let mut keys = BTreeSet::new();
    let mut entries = Vec::new();
    for entry in fs::read_dir(batch)? {
        let entry = entry?;
        if !entry.file_type()?.is_file() {
            return Err(CacheError::Invalid("cache eviction record type"));
        }
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| CacheError::Invalid("cache eviction record name"))?;
        let path = entry.path();
        let staged_bytes = entry.metadata()?.len();
        if name == SCRATCH && staged_bytes == 0 {
            continue;
        }
        let (key, manifest, allocation, linked) = parse_name(&name)?;
        if !keys.insert(key.clone()) || keys.len() > MAX_BATCH as usize {
            return Err(CacheError::Invalid("cache eviction batch size"));
        }
        if staged_bytes != 0 && read_header(&mut File::open(&path)?, &key)?.manifest != manifest {
            return Err(CacheError::Integrity("cache eviction record changed"));
        }
        entries.push(RemovedBlock {
            path,
            key,
            manifest,
            allocation,
            linked,
            staged_bytes,
        });
    }
    Ok(entries)
}

fn staged_path(batch: &Path, key: &Key, size: u64, allocated: u64, linked: bool) -> PathBuf {
    batch.join(format!(
        "{}-{:016x}-{size:016x}-{allocated:016x}-{}",
        key.0,
        key.1,
        u8::from(linked)
    ))
}

fn parse_name(name: &str) -> CacheResult<(Key, Manifest, u64, bool)> {
    let invalid = CacheError::Invalid("cache eviction record name");
    let (rest, linked) = name.rsplit_once('-').ok_or(invalid.clone())?;
    let (rest, allocated) = rest.rsplit_once('-').ok_or(invalid.clone())?;
    let (key, size) = rest.rsplit_once('-').ok_or(invalid.clone())?;
    let key = parse_key(key)?;
    let linked = match linked {
        "0" => false,
        "1" => true,
        _ => return Err(invalid),
    };
    let manifest = Manifest {
        hash: key.0.clone(),
        size: hex(size)?,
    };
    manifest.validate()?;
    manifest.chunk_len(key.1)?;
    Ok((key, manifest, hex(allocated)?, linked))
}

fn allocation(stat: &fs::Metadata) -> (u64, bool) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        (stat.blocks().saturating_mul(512), stat.nlink() > 1)
    }
    #[cfg(not(unix))]
    {
        let _ = stat;
        (0, false)
    }
}

fn compact(batch: &Path, retired: &Path) -> CacheResult<()> {
    // Replace the detached name atomically. Truncating its inode would corrupt hard links.
    let scratch = batch.join(SCRATCH);
    let marker = if regular_or_missing(&scratch)? {
        File::open(&scratch)?
    } else {
        File::create_new(&scratch)?
    };
    marker.sync_all()?;
    drop(marker);
    fs::rename(scratch, retired)?;
    Ok(())
}

fn operation_path(root: &Path, operation: [u8; 32]) -> PathBuf {
    root.join(DIR)
        .join(blake3::Hash::from_bytes(operation).to_hex().as_str())
}

fn batch_path(scope: &Path, committed_blocks: u64) -> PathBuf {
    scope.join(format!("{committed_blocks:016x}"))
}

fn sequence(entry: fs::DirEntry) -> CacheResult<(PathBuf, u64)> {
    if !entry.file_type()?.is_dir() {
        return Err(CacheError::Invalid("cache eviction batch type"));
    }
    let name = entry
        .file_name()
        .into_string()
        .map_err(|_| CacheError::Invalid("cache eviction batch name"))?;
    Ok((entry.path(), hex(&name)?))
}

fn hex(value: &str) -> CacheResult<u64> {
    if value.len() != 16
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(CacheError::Invalid("cache eviction number"));
    }
    u64::from_str_radix(value, 16).map_err(|_| CacheError::Invalid("cache eviction number"))
}

fn create_directory(path: &Path) -> CacheResult<()> {
    if !directory_exists(path)? {
        fs::create_dir(path)?;
    }
    sync(path.parent().ok_or(CacheError::Worker)?)
}

fn directory_exists(path: &Path) -> CacheResult<bool> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_dir() => Ok(true),
        Ok(_) => Err(CacheError::Invalid("cache eviction directory type")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn sync(path: &Path) -> CacheResult<()> {
    File::open(path)?.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CacheLimits, CancellationToken};

    #[test]
    fn reopen_compacts_an_already_detached_block_and_keeps_its_receipt() {
        let parent = tempfile::tempdir().unwrap();
        let root = parent.path().join("cache");
        let cache = crate::disk::DiskCache::open(&root, CacheLimits::default()).unwrap();
        let payload = b"cache record before compaction";
        let digest = blake3::hash(payload);
        let manifest = Manifest {
            hash: digest.to_hex().to_string(),
            size: payload.len() as u64,
        };
        cache
            .insert(
                &manifest,
                0,
                *digest.as_bytes(),
                payload,
                &CancellationToken::new(),
                |_, _| {},
            )
            .unwrap();
        let blocks = root.join("blocks");
        let operation = [42; 32];
        let scope = operation_path(&root, operation);
        let batch = scope.join("0000000000000000");
        create_directory(&root.join(DIR)).unwrap();
        create_directory(&scope).unwrap();
        create_directory(&batch).unwrap();
        let key = (manifest.hash.clone(), 0);
        let active = cache.lock().path(&key, "block");
        let (allocated, linked) = allocation(&fs::metadata(&active).unwrap());
        let detached = staged_path(&batch, &key, manifest.size, allocated, linked);
        fs::rename(active, &detached).unwrap();
        sync(&batch).unwrap();
        sync(&blocks).unwrap();
        drop(cache);
        assert_eq!(
            fs::metadata(&detached).unwrap().len(),
            manifest.size + HEADER
        );

        let mut reopened = Disk::open(&root, CacheLimits::default()).unwrap();
        assert_eq!(fs::metadata(&detached).unwrap().len(), 0);
        assert_eq!(reopened.bytes, 0);
        assert_eq!(reopened.coverage(&manifest).unwrap().cached_blocks, 0);
        let replayed = reopened.evict_exact(&manifest, operation, 0, 32).unwrap();
        assert_eq!(
            (replayed.blocks, replayed.bytes),
            (1, manifest.size + HEADER)
        );
        assert_eq!(replayed.allocated_bytes, allocated);
        reopened.acknowledge_exact(operation, 1).unwrap();
        assert!(!root.join(DIR).exists());
    }
}
