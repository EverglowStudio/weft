use super::{
    CHUNK_SIZE, FileError, FileResult, FileUse, Manifest, chunk_offset, manifest::ManifestFile,
};
use std::{
    collections::HashMap,
    fs::File,
    io::{Read, Seek, SeekFrom},
    sync::{Arc, Mutex},
};

pub(super) type Pins = Arc<Mutex<HashMap<String, usize>>>;

/// Independent descriptors for one immutable hash/size, with shared use of the entire CAS.
/// Path replacement and Item edits cannot retarget this handle. The use gate drops last.
/// Calls are synchronous and belong on a native blocking worker; no full scan runs on open.
pub struct FileReader {
    pub(super) file: File,
    pub(super) table: ManifestFile,
    pub(crate) manifest: Manifest,
    pub(super) _pin: ReadPin,
    pub(super) _file_use: FileUse,
}

impl FileReader {
    pub fn manifest(&self) -> &Manifest {
        &self.manifest
    }

    /// Read the first chunk intersecting `[start, end)`, verifying that entire chunk before
    /// returning its slice. At most CHUNK_SIZE bytes are allocated, even for a large range.
    /// Continue at `start + returned.len()` for a multi-chunk range. An empty range returns
    /// empty bytes, including at EOF; reversed or out-of-bounds ranges are rejected.
    pub fn read_at(&mut self, start: u64, end: u64) -> FileResult<bytes::Bytes> {
        if start > end || end > self.manifest.size {
            return Err(FileError::Invalid("reader range out of bounds"));
        }
        if start == end {
            return Ok(bytes::Bytes::new());
        }
        let index = start / CHUNK_SIZE as u64;
        let base = chunk_offset(index)?;
        let mut bytes = vec![0; self.manifest.chunk_len(index)?];
        self.file.seek(SeekFrom::Start(base))?;
        self.file.read_exact(&mut bytes)?;
        self.table.verify_chunk(index, &bytes)?;
        let from = (start - base) as usize;
        let to = (end - base).min(bytes.len() as u64) as usize;
        Ok(bytes::Bytes::from(bytes).slice(from..to))
    }
}

pub(super) struct ReadPin {
    pins: Pins,
    hash: String,
}

impl ReadPin {
    pub fn acquire(pins: &Pins, hash: &str) -> FileResult<Self> {
        let mut entries = pins.lock().unwrap_or_else(|error| error.into_inner());
        let count = entries.entry(hash.to_owned()).or_default();
        *count = count.checked_add(1).ok_or(FileError::Busy)?;
        Ok(Self {
            pins: pins.clone(),
            hash: hash.to_owned(),
        })
    }
}

impl Drop for ReadPin {
    fn drop(&mut self) {
        let mut entries = self.pins.lock().unwrap_or_else(|error| error.into_inner());
        if let Some(count) = entries.get_mut(&self.hash) {
            *count -= 1;
            if *count == 0 {
                entries.remove(&self.hash);
            }
        }
    }
}
