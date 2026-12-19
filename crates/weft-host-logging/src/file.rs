use crate::record::Record;
use std::{
    fs::{self, File, OpenOptions, TryLockError},
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::Arc,
};
use weft_core::files::FileLock;

pub const ACTIVE_FILE: &str = "host.jsonl";
pub const MAX_FILE_BYTES: u64 = 20 * 1024 * 1024;
pub const HISTORY_FILES: usize = 4;
pub(crate) const DEFAULT_LOCK_FILE: &str = "host.lock";
pub(crate) const DEFAULT_FILE_PREFIX: &str = "host";
const MAX_SINK_NAME_BYTES: usize = 64;

/// Original I/O causes remain available through source(); paths are not redacted.
#[derive(Debug, Clone, thiserror::Error)]
#[error("log {operation} at {path}: {source}")]
pub struct OutputError {
    pub operation: &'static str,
    pub path: PathBuf,
    #[source]
    pub source: Arc<io::Error>,
    /// A failed rollback after a partial append, if any. Also counted as an I/O error.
    pub rollback: Option<Arc<io::Error>>,
}

impl OutputError {
    pub(crate) fn new(operation: &'static str, path: &Path, source: io::Error) -> Self {
        Self {
            operation,
            path: path.to_owned(),
            source: Arc::new(source),
            rollback: None,
        }
    }
}

pub(crate) trait Sink: Send + 'static {
    fn append(&mut self, record: Record) -> Result<(), OutputError>;
    fn finish(&mut self) -> Result<(), OutputError>;
}

pub(crate) struct FileSink {
    directory: PathBuf,
    file_prefix: String,
    file: Option<File>,
    size: u64,
    overwritten_files: u64,
    _lock: FileLock,
}

fn is_valid_sink_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_SINK_NAME_BYTES
        && name != "."
        && name != ".."
        && !name.contains("..")
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

pub(crate) fn validate_sink_names(
    directory: &Path,
    lock_name: &str,
    file_prefix: &str,
) -> Result<(), OutputError> {
    if !is_valid_sink_name(lock_name) {
        return Err(OutputError::new(
            "validate lock name",
            directory,
            io::Error::new(io::ErrorKind::InvalidInput, "invalid log lock filename"),
        ));
    }
    if !is_valid_sink_name(file_prefix) {
        return Err(OutputError::new(
            "validate file prefix",
            directory,
            io::Error::new(io::ErrorKind::InvalidInput, "invalid log file prefix"),
        ));
    }
    if lock_name == log_filename(file_prefix, 0)
        || (1..=HISTORY_FILES).any(|index| lock_name == log_filename(file_prefix, index))
    {
        return Err(OutputError::new(
            "validate lock name",
            directory,
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "log lock filename must not collide with log output files",
            ),
        ));
    }
    Ok(())
}

impl FileSink {
    #[cfg(test)]
    pub fn open(directory: &Path) -> Result<Self, crate::InitError> {
        Self::open_named(directory, DEFAULT_LOCK_FILE, DEFAULT_FILE_PREFIX)
    }

    pub fn open_named(
        directory: &Path,
        lock_name: &str,
        file_prefix: &str,
    ) -> Result<Self, crate::InitError> {
        validate_sink_names(directory, lock_name, file_prefix)?;
        fs::create_dir_all(directory)
            .map_err(|error| OutputError::new("create directory", directory, error))?;
        let directory = fs::canonicalize(directory)
            .map_err(|error| OutputError::new("canonicalize directory", directory, error))?;
        let lock_path = directory.join(lock_name);
        regular_or_missing(&lock_path)?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock_path)
            .map_err(|error| OutputError::new("open lock", &lock_path, error))?;
        let lock = match FileLock::try_exclusive(lock) {
            Ok(lock) => lock,
            Err(TryLockError::WouldBlock) => return Err(crate::InitError::AlreadyOwned),
            Err(TryLockError::Error(error)) => {
                return Err(OutputError::new("lock", &lock_path, error).into());
            }
        };
        for index in 0..=HISTORY_FILES {
            let path = log_path_for(&directory, file_prefix, index);
            regular_or_missing(&path)?;
            validate_existing(&path)?;
        }
        let path = log_path_for(&directory, file_prefix, 0);
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .append(true)
            .open(&path)
            .map_err(|error| OutputError::new("open", &path, error))?;
        let size = file
            .metadata()
            .map_err(|error| OutputError::new("stat", &path, error))?
            .len();
        sync_directory(&directory)?;
        Ok(Self {
            directory,
            file_prefix: file_prefix.to_owned(),
            file: Some(file),
            size,
            overwritten_files: 0,
            _lock: lock,
        })
    }

    fn path_for(&self, index: usize) -> PathBuf {
        log_path_for(&self.directory, &self.file_prefix, index)
    }

    fn rotate(&mut self) -> Result<(), OutputError> {
        self.finish()?;
        drop(self.file.take());
        let oldest = self.path_for(HISTORY_FILES);
        match fs::remove_file(&oldest) {
            Ok(()) => self.overwritten_files = self.overwritten_files.saturating_add(1),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(OutputError::new("remove oldest", &oldest, error)),
        }
        for index in (0..HISTORY_FILES).rev() {
            let from = self.path_for(index);
            let to = self.path_for(index + 1);
            match fs::rename(&from, &to) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound && index != 0 => {}
                Err(error) => return Err(OutputError::new("rotate", &from, error)),
            }
        }
        let path = self.path_for(0);
        self.file = Some(
            OpenOptions::new()
                .create_new(true)
                .read(true)
                .append(true)
                .open(&path)
                .map_err(|error| OutputError::new("create active", &path, error))?,
        );
        self.size = 0;
        sync_directory(&self.directory)
    }
}

impl Sink for FileSink {
    fn append(&mut self, frame: Record) -> Result<(), OutputError> {
        if self.size + frame.len() as u64 > MAX_FILE_BYTES {
            self.rotate()?;
        }
        let record = frame.render(self.overwritten_files);
        debug_assert!(record.len() <= crate::MAX_RECORD_BYTES && record.ends_with(b"\n"));
        let path = self.path_for(0);
        let file = self
            .file
            .as_mut()
            .expect("active file while sink is healthy");
        if let Err(error) = file.write_all(&record) {
            let mut failure = OutputError::new("append", &path, error);
            failure.rollback = file.set_len(self.size).err().map(Arc::new);
            return Err(failure);
        }
        self.size += record.len() as u64;
        Ok(())
    }

    fn finish(&mut self) -> Result<(), OutputError> {
        let path = self.path_for(0);
        self.file
            .as_ref()
            .expect("active file while sink is healthy")
            .sync_all()
            .map_err(|error| OutputError::new("sync", &path, error))?;
        sync_directory(&self.directory)
    }
}

fn log_filename(file_prefix: &str, index: usize) -> String {
    if index == 0 {
        format!("{file_prefix}.jsonl")
    } else {
        format!("{file_prefix}.{index}.jsonl")
    }
}

pub(crate) fn log_path_for(directory: &Path, file_prefix: &str, index: usize) -> PathBuf {
    directory.join(log_filename(file_prefix, index))
}

#[cfg(test)]
pub(crate) fn log_path(directory: &Path, index: usize) -> PathBuf {
    log_path_for(directory, DEFAULT_FILE_PREFIX, index)
}

fn regular_or_missing(path: &Path) -> Result<(), OutputError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Ok(_) => Err(OutputError::new(
            "validate path",
            path,
            io::Error::other("log path is not a regular file"),
        )),
        Err(error) => Err(OutputError::new("stat", path, error)),
    }
}

fn validate_existing(path: &Path) -> Result<(), OutputError> {
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(OutputError::new("open existing", path, error)),
    };
    let size = file
        .metadata()
        .map_err(|error| OutputError::new("stat", path, error))?
        .len();
    if size > MAX_FILE_BYTES {
        return Err(OutputError::new(
            "validate size",
            path,
            io::Error::other("existing log exceeds 20 MiB"),
        ));
    }
    if size != 0 {
        file.seek(SeekFrom::End(-1))
            .map_err(|error| OutputError::new("seek tail", path, error))?;
        let mut tail = [0];
        file.read_exact(&mut tail)
            .map_err(|error| OutputError::new("read tail", path, error))?;
        if tail != *b"\n" {
            return Err(OutputError::new(
                "validate tail",
                path,
                io::Error::other("existing log has an incomplete final record"),
            ));
        }
    }
    Ok(())
}

fn sync_directory(path: &Path) -> Result<(), OutputError> {
    #[cfg(unix)]
    File::open(path)
        .and_then(|file| file.sync_all())
        .map_err(|error| OutputError::new("sync directory", path, error))?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}
