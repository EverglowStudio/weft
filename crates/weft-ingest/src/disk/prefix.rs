//! Full-block receipts for one private recovery name and immutable source.
use super::{Error, Result, regular_or_missing};
use std::{
    fs::{File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};
use weft_core::{
    diagnostics::file_io::{Io, IoKind},
    files::CHUNK_SIZE,
};
use weft_plugin_sdk::CancellationToken;

const HASH_BYTES: u64 = blake3::OUT_LEN as u64;

fn log_end(bytes: u64) -> u64 {
    (1 + bytes / CHUNK_SIZE as u64) * HASH_BYTES
}

// The first digest binds the following 32-byte BLAKE3 entries to this transfer.
// Only complete blocks have entries, including when the provider splits a block.
pub(super) struct ChunkLog {
    path: PathBuf,
    identity: blake3::Hash,
    file: Option<File>,
}

impl ChunkLog {
    pub fn new(raw: &Path, target: &str, version: &str) -> Self {
        let mut binding = blake3::Hasher::new_derive_key("weft ingest stage blocks v1");
        let file_name = raw
            .file_name()
            .map(|name| name.as_encoded_bytes())
            .unwrap_or_default();
        for field in [file_name, target.as_bytes(), version.as_bytes()] {
            binding.update(&(field.len() as u64).to_le_bytes());
            binding.update(field);
        }
        Self {
            path: raw.with_extension("chunks"),
            identity: binding.finalize(),
            file: None,
        }
    }

    pub fn append(&mut self, digest: &[u8; 32]) -> io::Result<()> {
        let file = match &mut self.file {
            Some(file) => file,
            None => {
                let mut file = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&self.path)?;
                Io::new(&mut file, IoKind::Manifest).write_all(self.identity.as_bytes())?;
                self.file.insert(file)
            }
        };
        Io::new(file, IoKind::Manifest).write_all(digest)
    }

    pub fn sync(&self, raw: &Path) -> Result<()> {
        if let Some(log) = &self.file {
            // Only the recovery name needs to survive. The original live CAS
            // writer separately owns the durability of its private candidate.
            File::open(raw)?.sync_data()?;
            log.sync_data()?;
            let parent = raw
                .parent()
                .ok_or(Error::Invalid("staging path has no parent directory"))?;
            File::open(parent)?.sync_all()?;
        }
        Ok(())
    }

    /// Called after the writer has joined. Missing or shared logs cannot be
    /// used for recovery. Never extend a short log to the end of a Read.
    pub fn discard_after(path: &Path, start: u64) -> Result<()> {
        if let Some(log) = exclusive_file(path)? {
            let end = log_end(start);
            if log.metadata()?.len() > end {
                log.set_len(end)?;
                log.sync_all()?;
            }
        }
        Ok(())
    }

    pub fn recover(
        mut self,
        raw: &Path,
        limit: u64,
        stop: &CancellationToken,
    ) -> Result<Option<Recovered>> {
        let Some(mut data) = exclusive_file(raw)? else {
            return Ok(None);
        };
        let Some(mut log) = exclusive_file(&self.path)? else {
            return Ok(None);
        };
        let mut digest = [0; blake3::OUT_LEN];
        if !read_exact(&mut log, &mut digest)? || &digest != self.identity.as_bytes() {
            return Ok(None);
        }
        let mut buffer = vec![0; CHUNK_SIZE];
        let mut whole = blake3::Hasher::new();
        let mut bytes = 0;
        let blocks = (data.metadata()?.len().min(limit) / CHUNK_SIZE as u64)
            .min((log.metadata()?.len().saturating_sub(HASH_BYTES)) / HASH_BYTES);
        for _ in 0..blocks {
            if stop.is_cancelled() {
                return Err(Error::Cancelled);
            }
            if !read_exact(&mut Io::new(&mut log, IoKind::Manifest), &mut digest)?
                || !read_exact(&mut Io::new(&mut data, IoKind::Content), &mut buffer)?
                || blake3::hash(&buffer).as_bytes() != &digest
            {
                break;
            }
            whole.update(&buffer);
            bytes += CHUNK_SIZE as u64;
        }
        if stop.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if bytes == 0 {
            return Ok(None);
        }
        // Neither file is modified until the SQL claim and immutable resolve
        // settle. A cancelled scan leaves every unexamined byte available.
        self.file = Some(log);
        Ok(Some(Recovered {
            data,
            log: self,
            whole,
            bytes,
        }))
    }

    /// Verify every block in `[0..resume_from)`, fold them into both full-file
    /// BLAKE3 and SHA-256 hashers, truncate any unverified tail, and position
    /// both files at `resume_from` for continued appending.
    pub fn recover_exact(
        &mut self,
        raw: &Path,
        resume_from: u64,
    ) -> Result<(Streamed, crate::sha256::Sha256)> {
        if resume_from == 0 || !resume_from.is_multiple_of(CHUNK_SIZE as u64) {
            return Err(Error::Invalid("resume offset must align to chunk boundary"));
        }
        let Some(mut data) = exclusive_file(raw)? else {
            return Err(Error::SourceChanged);
        };
        let Some(mut log) = exclusive_file(&self.path)? else {
            return Err(Error::SourceChanged);
        };
        let mut digest = [0; blake3::OUT_LEN];
        if !read_exact(&mut log, &mut digest)? || &digest != self.identity.as_bytes() {
            return Err(Error::SourceChanged);
        }
        let blocks = resume_from / CHUNK_SIZE as u64;
        let expected_log_end = log_end(resume_from);
        if data.metadata()?.len() < resume_from || log.metadata()?.len() < expected_log_end {
            return Err(Error::SourceChanged);
        }
        let mut buffer = vec![0; CHUNK_SIZE];
        let mut whole = blake3::Hasher::new();
        let mut sha256 = crate::sha256::Sha256::new();
        for _ in 0..blocks {
            if !read_exact(&mut Io::new(&mut log, IoKind::Manifest), &mut digest)?
                || !read_exact(&mut Io::new(&mut data, IoKind::Content), &mut buffer)?
                || blake3::hash(&buffer).as_bytes() != &digest
            {
                return Err(Error::SourceChanged);
            }
            whole.update(&buffer);
            sha256.update(&buffer);
        }
        log.set_len(expected_log_end)?;
        log.seek(SeekFrom::Start(expected_log_end))?;
        data.set_len(resume_from)?;
        data.seek(SeekFrom::Start(resume_from))?;
        self.file = Some(log);
        Ok((Streamed::new(data, whole), sha256))
    }
}

pub(crate) struct Recovered {
    data: File,
    log: ChunkLog,
    whole: blake3::Hasher,
    pub bytes: u64,
}

impl Recovered {
    pub(super) fn into_writer(mut self) -> Result<(Streamed, ChunkLog)> {
        let end = log_end(self.bytes);
        let log = self.log.file.as_mut().unwrap();
        log.set_len(end)?;
        log.seek(SeekFrom::Start(end))?;
        self.data.set_len(self.bytes)?;
        self.data.seek(SeekFrom::Start(self.bytes))?;
        Ok((Streamed::new(self.data, self.whole), self.log))
    }
}

// Old private CAS aliases are removed before this check. Never reopen a
// published or otherwise shared inode for append or truncation.
fn exclusive_file(path: &Path) -> Result<Option<File>> {
    regular_or_missing(path)?;
    match OpenOptions::new().read(true).write(true).open(path) {
        Ok(file) if file.metadata()?.nlink() == 1 => Ok(Some(file)),
        Ok(_) => Ok(None),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn read_exact(input: &mut impl Read, bytes: &mut [u8]) -> io::Result<bool> {
    match input.read_exact(bytes) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => Ok(false),
        Err(error) => Err(error),
    }
}

// Unknown-length transfers and recovered scratch use the ordinary CAS import
// after EOF. The whole hash includes the prefix already verified on this run.
pub(super) struct Streamed {
    pub file: File,
    pub whole: blake3::Hasher,
    block: blake3::Hasher,
}

impl Streamed {
    pub fn new(file: File, whole: blake3::Hasher) -> Self {
        Self {
            file,
            whole,
            block: blake3::Hasher::new(),
        }
    }

    pub fn write(&mut self, mut bytes: &[u8], log: &mut ChunkLog) -> io::Result<()> {
        Io::new(&mut self.file, IoKind::Content).write_all(bytes)?;
        self.whole.update(bytes);
        while !bytes.is_empty() {
            let count = bytes.len().min(CHUNK_SIZE - self.block.count() as usize);
            self.block.update(&bytes[..count]);
            if self.block.count() == CHUNK_SIZE as u64 {
                log.append(self.block.finalize().as_bytes())?;
                self.block.reset();
            }
            bytes = &bytes[count..];
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_matching_complete_blocks_in_both_private_files_can_resume() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("test.part");
        let log_path = path.with_extension("chunks");
        let length = CHUNK_SIZE as u64;
        let stop = CancellationToken::new();
        let restore = |target, version| {
            ChunkLog::new(&path, target, version)
                .recover(&path, length * 4, &stop)
                .unwrap()
        };
        let mut log = ChunkLog::new(&path, "target", "v1");
        let data = vec![42; CHUNK_SIZE * 3];
        std::fs::write(&path, &data).unwrap();
        assert!(restore("target", "v1").is_none());
        for bytes in data.as_chunks::<CHUNK_SIZE>().0 {
            log.append(blake3::hash(bytes).as_bytes()).unwrap();
        }
        drop(log);
        assert!(restore("other", "v1").is_none());
        assert!(restore("target", "v2").is_none());
        let alias = root.path().join("other-owner");
        std::fs::hard_link(&path, &alias).unwrap();
        assert!(restore("target", "v1").is_none());
        std::fs::remove_file(alias).unwrap();
        OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(3 * length - 1)
            .unwrap();
        assert_eq!(restore("target", "v1").unwrap().bytes, 2 * length);
        OpenOptions::new()
            .write(true)
            .open(&log_path)
            .unwrap()
            .set_len(3 * HASH_BYTES - 1)
            .unwrap();
        let prefix = restore("target", "v1").unwrap();
        assert_eq!(prefix.bytes, length);
        let (mut stream, mut log) = prefix.into_writer().unwrap();
        stream.write(&data[..127], &mut log).unwrap();
        stream.write(&data[127..CHUNK_SIZE], &mut log).unwrap();
        drop((stream, log));
        assert_eq!(restore("target", "v1").unwrap().bytes, 2 * length);
    }
}
