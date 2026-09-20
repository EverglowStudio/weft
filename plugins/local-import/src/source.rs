//! Descriptor-relative access; no symlinks or parent traversal below the selected root.
use crate::work::{Result, Stop};
use rustix::fs::{Mode, OFlags, open, openat};
use serde::Deserialize;
use std::{
    ffi::{OsStr, OsString},
    fs::{self, File, Metadata},
    io::{self, Read, Seek, SeekFrom},
    os::unix::{
        ffi::{OsStrExt, OsStringExt},
        fs::MetadataExt,
    },
    path::{Component, Path, PathBuf},
};
use weft_plugin_sdk::{ConnectError, MAX_CHUNK_BYTES, Target};

pub const MAX_CONTEXT_BYTES: usize = 8 * 1024;
pub const MAX_RELATIVE_BYTES: usize = 1536;
const PREFIX: &str = "local:v1:";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Context {
    root: PathBuf,
}

pub(crate) struct Root {
    pub file: File,
    pub path: PathBuf,
    pub scope: String,
    pub identity: (u64, u64),
    pub directory: bool,
}

impl Root {
    pub fn open(context: &[u8], stop: &Stop) -> Result<Self> {
        stop.check()?;
        if context.is_empty() || context.len() > MAX_CONTEXT_BYTES {
            return Err(ConnectError::invalid_argument(
                "context must be bounded root JSON",
            ));
        }
        let context: Context = serde_json::from_slice(context).map_err(|_| {
            ConnectError::invalid_argument("expected JSON object with absolute root")
        })?;
        let selected: PathBuf = context.root.components().collect();
        if !selected.is_absolute()
            || selected
                .components()
                .any(|part| matches!(part, Component::ParentDir))
        {
            return Err(ConnectError::invalid_argument(
                "root must be absolute without parent traversal",
            ));
        }
        let before = fs::symlink_metadata(&selected).map_err(io_error)?;
        if !(before.is_file() || before.is_dir()) {
            return Err(ConnectError::failed_precondition(
                "root must be a regular file or directory, not a symlink",
            ));
        }
        let path = fs::canonicalize(&selected).map_err(io_error)?;
        let file = open_file(&path, before.is_dir())?;
        let after = file.metadata().map_err(io_error)?;
        if fingerprint(&before) != fingerprint(&after)
            || fingerprint(&fs::symlink_metadata(selected).map_err(io_error)?)
                != fingerprint(&before)
        {
            return Err(changed());
        }
        let mut key = blake3::Hasher::new();
        key.update(b"weft-local-root-v1\0");
        key.update(path.as_os_str().as_bytes());
        key.update(&after.dev().to_le_bytes());
        key.update(&after.ino().to_le_bytes());
        Ok(Self {
            file,
            path,
            scope: key.finalize().to_hex().to_string(),
            identity: identity(&after),
            directory: after.is_dir(),
        })
    }

    pub fn id(&self, relative: &[u8]) -> Result<String> {
        validate_relative(relative)?;
        Ok(format!("{PREFIX}{}:{}", self.scope, hex(relative)))
    }

    pub fn relative(&self, id: &str) -> Result<Vec<u8>> {
        if id.is_empty() {
            return Ok(Vec::new());
        }
        let rest = id
            .strip_prefix(PREFIX)
            .ok_or_else(|| ConnectError::invalid_argument("invalid local target ID"))?;
        let (scope, relative) = rest
            .split_once(':')
            .ok_or_else(|| ConnectError::invalid_argument("invalid local target ID"))?;
        if scope != self.scope {
            return Err(ConnectError::failed_precondition(
                "selected root identity changed",
            ));
        }
        let relative = unhex(relative, MAX_RELATIVE_BYTES)?;
        validate_relative(&relative)?;
        Ok(relative)
    }

    pub fn check(&self, stop: &Stop) -> Result<()> {
        stop.check()?;
        let current = fs::symlink_metadata(&self.path).map_err(|_| changed())?;
        if current.file_type().is_symlink() || identity(&current) != self.identity {
            return Err(changed());
        }
        Ok(())
    }

    pub fn open_relative(&self, relative: &[u8], stop: &Stop) -> Result<File> {
        self.check(stop)?;
        validate_relative(relative)?;
        if relative.is_empty() {
            // Open again, instead of sharing a seek offset with File::try_clone.
            return open_file(&self.path, self.directory);
        }
        if !self.directory {
            return Err(ConnectError::invalid_argument(
                "file roots have no descendants",
            ));
        }
        let mut current = self.file.try_clone().map_err(io_error)?;
        let mut components = relative.split(|byte| *byte == b'/').peekable();
        while let Some(component) = components.next() {
            stop.check()?;
            let mut flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK;
            if components.peek().is_some() {
                flags |= OFlags::DIRECTORY;
            }
            let fd = openat(&current, OsStr::from_bytes(component), flags, Mode::empty())
                .map_err(|error| io_error(error.into()))?;
            current = File::from(fd);
        }
        self.check(stop)?;
        Ok(current)
    }

    pub fn name(&self, relative: &[u8]) -> String {
        let name = if relative.is_empty() {
            self.path.file_name().unwrap_or_else(|| OsStr::new("/"))
        } else {
            OsStr::from_bytes(relative.rsplit(|byte| *byte == b'/').next().unwrap())
        };
        name.to_str().unwrap_or("<non-UTF-8 name>").to_owned()
    }
}

fn open_file(path: &Path, directory: bool) -> Result<File> {
    let mut flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK;
    if directory {
        flags |= OFlags::DIRECTORY;
    }
    open(path, flags, Mode::empty())
        .map(File::from)
        .map_err(|error| io_error(error.into()))
}

pub(crate) fn validate_relative(relative: &[u8]) -> Result<()> {
    if relative.len() > MAX_RELATIVE_BYTES {
        return Err(ConnectError::resource_exhausted(
            "relative path exceeds 1536 bytes",
        ));
    }
    if relative.contains(&0)
        || (!relative.is_empty()
            && relative
                .split(|b| *b == b'/')
                .any(|part| part.is_empty() || part == b"." || part == b".."))
    {
        return Err(ConnectError::invalid_argument("invalid root-relative path"));
    }
    Ok(())
}

pub(crate) fn child(relative: &[u8], name: &[u8]) -> Result<Vec<u8>> {
    let mut result = relative.to_vec();
    if !result.is_empty() {
        result.push(b'/');
    }
    result.extend_from_slice(name);
    validate_relative(&result)?;
    Ok(result)
}

pub(crate) fn identity(metadata: &Metadata) -> (u64, u64) {
    (metadata.dev(), metadata.ino())
}

pub(crate) fn fingerprint(metadata: &Metadata) -> String {
    let mut hash = blake3::Hasher::new();
    hash.update(b"weft-local-stat-v1\0");
    for value in [
        metadata.dev(),
        metadata.ino(),
        metadata.len(),
        u64::from(metadata.mode()),
    ] {
        hash.update(&value.to_le_bytes());
    }
    for value in [
        metadata.mtime(),
        metadata.mtime_nsec(),
        metadata.ctime(),
        metadata.ctime_nsec(),
    ] {
        hash.update(&value.to_le_bytes());
    }
    hash.finalize().to_hex().to_string()
}

pub(crate) fn io_error(error: io::Error) -> ConnectError {
    let message = format!("local file I/O: {error}");
    match error.kind() {
        io::ErrorKind::NotFound => ConnectError::not_found(message),
        io::ErrorKind::PermissionDenied => ConnectError::permission_denied(message),
        io::ErrorKind::InvalidInput => ConnectError::invalid_argument(message),
        _ => ConnectError::failed_precondition(message),
    }
}

pub(crate) fn changed() -> ConnectError {
    ConnectError::failed_precondition("local source changed; rediscover or resolve again")
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8] = b"0123456789abcdef";
    let mut result = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        result.push(DIGITS[usize::from(byte >> 4)] as char);
        result.push(DIGITS[usize::from(byte & 15)] as char);
    }
    result
}

pub(crate) fn unhex(value: &str, limit: usize) -> Result<Vec<u8>> {
    if value.len() > limit * 2 || !value.len().is_multiple_of(2) {
        return Err(ConnectError::invalid_argument(
            "invalid local identifier encoding",
        ));
    }
    let digit = |byte| match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        _ => Err(ConnectError::invalid_argument(
            "invalid local identifier encoding",
        )),
    };
    value
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| Ok(digit(pair[0])? * 16 + digit(pair[1])?))
        .collect()
}

pub(crate) struct ReadState {
    root: Root,
    relative: Vec<u8>,
    file: File,
    version: String,
    pub offset: u64,
    pub end: u64,
}

impl ReadState {
    pub fn open(
        root: Root,
        target: &Target,
        offset: u64,
        length: Option<u64>,
        stop: &Stop,
    ) -> Result<Self> {
        let relative = root.relative(&target.id)?;
        if target.id.is_empty()
            || target.version.is_empty()
            || target.directory
            || std::str::from_utf8(&relative).is_err()
        {
            return Err(ConnectError::invalid_argument(
                "read requires a resolved regular file",
            ));
        }
        let file = root.open_relative(&relative, stop)?;
        let metadata = file.metadata().map_err(io_error)?;
        if !metadata.is_file()
            || fingerprint(&metadata) != target.version
            || target.size != Some(metadata.len())
        {
            return Err(changed());
        }
        let end = match length {
            Some(length) => offset
                .checked_add(length)
                .ok_or_else(|| ConnectError::out_of_range("range overflow"))?,
            None => metadata.len(),
        };
        if offset > end || end > metadata.len() {
            return Err(ConnectError::out_of_range("range exceeds file size"));
        }
        Ok(Self {
            root,
            relative,
            file,
            version: target.version.clone(),
            offset,
            end,
        })
    }

    fn check(&self, stop: &Stop) -> Result<()> {
        self.root.check(stop)?;
        let current = self.root.open_relative(&self.relative, stop)?;
        if fingerprint(&current.metadata().map_err(io_error)?) != self.version
            || fingerprint(&self.file.metadata().map_err(io_error)?) != self.version
        {
            return Err(changed());
        }
        Ok(())
    }

    pub fn next(mut self, stop: &Stop) -> Result<(Self, Vec<u8>)> {
        self.check(stop)?;
        let length = (self.end - self.offset).min(MAX_CHUNK_BYTES as u64) as usize;
        let mut data = vec![0; length];
        self.file
            .seek(SeekFrom::Start(self.offset))
            .map_err(io_error)?;
        let mut filled = 0;
        while filled < data.len() {
            stop.check()?;
            match self.file.read(&mut data[filled..]) {
                Ok(0) => return Err(changed()),
                Ok(count) => filled += count,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(io_error(error)),
            }
        }
        self.check(stop)?;
        self.offset += length as u64;
        Ok((self, data))
    }
}

pub(crate) fn relative_path(relative: &[u8]) -> PathBuf {
    PathBuf::from(OsString::from_vec(relative.to_vec()))
}
