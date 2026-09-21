use super::{
    CHUNK_SIZE, FileError, FileResult, MAX_FILE_SIZE, MAX_MANIFEST_PAGE_CHUNKS, chunk_offset,
    validate_hash,
};
use std::{
    borrow::BorrowMut,
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
    path::Path,
};

const MAGIC: &[u8; 8] = b"WEFTFL02";
// Version 2: magic, lowercase whole-file hash, LE u64 byte size, LE u64 chunk count,
// followed by exactly count raw 32-byte BLAKE3 hashes. Version 1 is not accepted.
pub(super) const HEADER_SIZE: u64 = 88;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Manifest {
    pub hash: String,
    pub size: u64,
}

impl Manifest {
    pub fn validate(&self) -> FileResult<()> {
        validate_hash(&self.hash)?;
        if self.size > MAX_FILE_SIZE {
            return Err(FileError::Invalid("manifest exceeds maximum file size"));
        }
        if self.size == 0 && self.hash != blake3::hash(&[]).to_hex().as_str() {
            return Err(FileError::Integrity("empty file hash"));
        }
        Ok(())
    }

    pub fn chunk_count(&self) -> u64 {
        self.size.div_ceil(CHUNK_SIZE as u64)
    }

    pub fn chunk_len(&self, index: u64) -> FileResult<usize> {
        self.validate()?;
        if index >= self.chunk_count() {
            return Err(FileError::Invalid("chunk index out of bounds"));
        }
        let remaining = self
            .size
            .checked_sub(chunk_offset(index)?)
            .ok_or(FileError::Invalid("chunk offset out of bounds"))?;
        Ok(remaining.min(CHUNK_SIZE as u64) as usize)
    }

    fn page_len(&self, start: u64) -> FileResult<usize> {
        self.validate()?;
        let count = self.chunk_count();
        // An empty file has one valid empty page at zero; nonempty files require an actual chunk.
        if start > count || (start == count && count != 0) {
            return Err(FileError::Invalid("manifest page start out of bounds"));
        }
        Ok((count - start).min(MAX_MANIFEST_PAGE_CHUNKS as u64) as usize)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ManifestPage {
    pub hash: String,
    pub start: u64,
    pub chunk_hashes: Vec<[u8; 32]>,
}

impl ManifestPage {
    /// Every requested page must contain the entire bounded slice, including a short final page.
    pub fn validate(&self, manifest: &Manifest, expected_start: u64) -> FileResult<()> {
        let expected_len = manifest.page_len(expected_start)?;
        if self.hash != manifest.hash || self.start != expected_start {
            return Err(FileError::Integrity("manifest page identity or start"));
        }
        if self.chunk_hashes.len() != expected_len {
            return Err(FileError::Invalid("manifest page chunk count"));
        }
        Ok(())
    }
}

/// Own an independently opened descriptor or exclusively borrow one; never clone seek state.
pub(super) struct ManifestFile<F = File> {
    pub summary: Manifest,
    file: F,
}

impl ManifestFile {
    /// Validate only the fixed header and file length; hash table entries are read on demand.
    pub fn open(path: &Path, hash: &str) -> FileResult<Self> {
        validate_hash(hash)?;
        Self::from_file(File::open(path)?, hash)
    }
}

impl<F: BorrowMut<File>> ManifestFile<F> {
    /// Own or borrow an existing descriptor without cloning its open-file description.
    pub(super) fn from_file(mut file: F, hash: &str) -> FileResult<Self> {
        validate_hash(hash)?;
        let metadata = file.borrow_mut().metadata()?;
        if !metadata.is_file() || metadata.len() < HEADER_SIZE {
            return Err(FileError::Invalid("persisted manifest length"));
        }
        file.borrow_mut().seek(SeekFrom::Start(0))?;
        let mut header = [0; HEADER_SIZE as usize];
        file.borrow_mut().read_exact(&mut header)?;
        if &header[..8] != MAGIC || &header[8..72] != hash.as_bytes() {
            return Err(FileError::Integrity(
                "persisted manifest version or identity",
            ));
        }
        let size = u64::from_le_bytes(header[72..80].try_into().unwrap());
        let count = u64::from_le_bytes(header[80..88].try_into().unwrap());
        let summary = Manifest {
            hash: hash.to_owned(),
            size,
        };
        summary.validate()?;
        if count != summary.chunk_count() || metadata.len() != table_offset(count)? {
            return Err(FileError::Invalid("persisted manifest bounds"));
        }
        Ok(Self { summary, file })
    }

    pub fn chunk_hash(&mut self, index: u64) -> FileResult<[u8; 32]> {
        self.summary.chunk_len(index)?;
        self.file
            .borrow_mut()
            .seek(SeekFrom::Start(table_offset(index)?))?;
        let mut hash = [0; 32];
        self.file.borrow_mut().read_exact(&mut hash)?;
        Ok(hash)
    }

    pub fn page(&mut self, start: u64) -> FileResult<ManifestPage> {
        let length = self.summary.page_len(start)?;
        self.file
            .borrow_mut()
            .seek(SeekFrom::Start(table_offset(start)?))?;
        let mut chunk_hashes = vec![[0; 32]; length];
        for hash in &mut chunk_hashes {
            self.file.borrow_mut().read_exact(hash)?;
        }
        Ok(ManifestPage {
            hash: self.summary.hash.clone(),
            start,
            chunk_hashes,
        })
    }

    pub fn verify_chunk(&mut self, index: u64, bytes: &[u8]) -> FileResult<()> {
        if bytes.len() != self.summary.chunk_len(index)? {
            return Err(FileError::Integrity("chunk length"));
        }
        if blake3::hash(bytes).as_bytes() != &self.chunk_hash(index)? {
            return Err(FileError::Integrity("chunk hash"));
        }
        Ok(())
    }
}

fn table_offset(index: u64) -> FileResult<u64> {
    index
        .checked_mul(32)
        .and_then(|offset| offset.checked_add(HEADER_SIZE))
        .ok_or(FileError::Invalid("manifest offset overflow"))
}

pub(super) fn write_header(file: &mut File, manifest: &Manifest) -> FileResult<()> {
    manifest.validate()?;
    file.seek(SeekFrom::Start(0))?;
    file.write_all(MAGIC)?;
    file.write_all(manifest.hash.as_bytes())?;
    file.write_all(&manifest.size.to_le_bytes())?;
    file.write_all(&manifest.chunk_count().to_le_bytes())?;
    Ok(())
}
