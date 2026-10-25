use crate::{
    BoxFuture, CancellationToken, MediaError, MediaResult, MediaSource, READ_BLOCK_BYTES,
    ReadChannel, Representation, SourceDescriptor, SourceIdentity, SourceRead,
};
use std::sync::{Arc, Mutex};
use weft_core::files::{FileError, FileReader};

/// Owns a real `weft-core` CAS reader and its pin. No additional CAS copy or full scan on open.
pub struct PinnedFileSource {
    descriptor: SourceDescriptor,
    reader: Arc<Mutex<Option<FileReader>>>,
}

impl PinnedFileSource {
    pub fn new(reader: FileReader) -> Self {
        let manifest = reader.manifest();
        Self {
            descriptor: SourceDescriptor {
                identity: SourceIdentity::Cas {
                    hash: manifest.hash.clone(),
                },
                size: manifest.size,
                representation: Representation::Original,
                channel: ReadChannel::Pinned,
            },
            reader: Arc::new(Mutex::new(Some(reader))),
        }
    }
}

impl MediaSource for PinnedFileSource {
    fn descriptor(&self) -> SourceDescriptor {
        self.descriptor.clone()
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, MediaResult<SourceRead>> {
        let reader = self.reader.clone();
        let source = self.descriptor.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                validate_read(&source, offset, length, &cancel)?;
                let mut reader = reader.lock().unwrap_or_else(|e| e.into_inner());
                let bytes = reader
                    .as_mut()
                    .ok_or(MediaError::Closed)?
                    .read_at(offset, offset + length as u64)
                    .map_err(file_error)?;
                check_cancel(&cancel)?;
                if bytes.len() != length {
                    return Err(MediaError::InvalidInput);
                }
                Ok(SourceRead { source, bytes })
            })
            .await
            .map_err(|_| MediaError::Worker)?
        })
    }

    fn close(&self) -> BoxFuture<'_, MediaResult<()>> {
        let reader = self.reader.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                reader.lock().unwrap_or_else(|e| e.into_inner()).take();
            })
            .await
            .map_err(|_| MediaError::Worker)
        })
    }
}

fn validate_read(
    source: &SourceDescriptor,
    offset: u64,
    length: usize,
    cancel: &CancellationToken,
) -> MediaResult<()> {
    check_cancel(cancel)?;
    let end = offset
        .checked_add(length as u64)
        .ok_or(MediaError::InvalidInput)?;
    if length > READ_BLOCK_BYTES
        || end > source.size
        || (length > 0 && offset / READ_BLOCK_BYTES as u64 != (end - 1) / READ_BLOCK_BYTES as u64)
    {
        return Err(MediaError::InvalidInput);
    }
    Ok(())
}

fn check_cancel(cancel: &CancellationToken) -> MediaResult<()> {
    if cancel.is_cancelled() {
        Err(MediaError::Cancelled)
    } else {
        Ok(())
    }
}

fn file_error(error: FileError) -> MediaError {
    match error {
        FileError::Integrity(_) => MediaError::Integrity,
        FileError::Invalid(_) => MediaError::InvalidInput,
        FileError::Cancelled => MediaError::Cancelled,
        FileError::Busy => MediaError::Busy,
        FileError::Task(_) | FileError::Worker(_) => MediaError::Worker,
        _ => MediaError::Io,
    }
}

#[cfg(unix)]
mod local {
    use super::*;
    use std::{
        fs::{self, File, Metadata},
        io::{Read, Seek, SeekFrom},
        os::unix::fs::MetadataExt,
        path::{Path, PathBuf},
    };

    /// Early preview of an ordinary local file, not a verified CAS object.
    /// Open on a blocking worker. Replacement/in-place edits invalidate the source.
    pub struct LocalFileSource {
        descriptor: SourceDescriptor,
        path: PathBuf,
        file: Arc<Mutex<Option<File>>>,
    }

    impl LocalFileSource {
        pub fn open(path: impl AsRef<Path>) -> MediaResult<Self> {
            let path = std::path::absolute(path).map_err(|_| MediaError::Io)?;
            let file = File::open(&path).map_err(|_| MediaError::Io)?;
            let metadata = file.metadata().map_err(|_| MediaError::Io)?;
            if !metadata.is_file() {
                return Err(MediaError::InvalidInput);
            }
            let descriptor = describe(&metadata);
            descriptor.validate()?;
            check_version(&path, &file, &descriptor)?;
            Ok(Self {
                descriptor,
                path,
                file: Arc::new(Mutex::new(Some(file))),
            })
        }
    }

    fn describe(metadata: &Metadata) -> SourceDescriptor {
        SourceDescriptor {
            identity: SourceIdentity::Versioned {
                source_id: format!("local:{}:{}", metadata.dev(), metadata.ino()),
                version: format!(
                    "{}:{}:{}:{}:{}",
                    metadata.len(),
                    metadata.mtime(),
                    metadata.mtime_nsec(),
                    metadata.ctime(),
                    metadata.ctime_nsec()
                ),
            },
            size: metadata.len(),
            representation: Representation::Original,
            channel: ReadChannel::Pinned,
        }
    }

    fn check_version(path: &Path, file: &File, expected: &SourceDescriptor) -> MediaResult<()> {
        let handle = file.metadata().map_err(|_| MediaError::Io)?;
        let named = fs::metadata(path).map_err(|_| MediaError::SourceChanged)?;
        if !handle.is_file()
            || !named.is_file()
            || &describe(&handle) != expected
            || &describe(&named) != expected
        {
            return Err(MediaError::SourceChanged);
        }
        Ok(())
    }

    impl MediaSource for LocalFileSource {
        fn descriptor(&self) -> SourceDescriptor {
            self.descriptor.clone()
        }

        fn read_at(
            &self,
            offset: u64,
            length: usize,
            cancel: CancellationToken,
        ) -> BoxFuture<'_, MediaResult<SourceRead>> {
            let file = self.file.clone();
            let path = self.path.clone();
            let source = self.descriptor.clone();
            Box::pin(async move {
                tokio::task::spawn_blocking(move || {
                    validate_read(&source, offset, length, &cancel)?;
                    let mut file = file.lock().unwrap_or_else(|e| e.into_inner());
                    let file = file.as_mut().ok_or(MediaError::Closed)?;
                    check_version(&path, file, &source)?;
                    let mut bytes = vec![0; length];
                    file.seek(SeekFrom::Start(offset))
                        .map_err(|_| MediaError::Io)?;
                    let read = file.read_exact(&mut bytes);
                    // Prefer identity invalidation over a short-read I/O symptom.
                    check_version(&path, file, &source)?;
                    read.map_err(|_| MediaError::Io)?;
                    check_cancel(&cancel)?;
                    Ok(SourceRead {
                        source,
                        bytes: bytes.into(),
                    })
                })
                .await
                .map_err(|_| MediaError::Worker)?
            })
        }

        fn close(&self) -> BoxFuture<'_, MediaResult<()>> {
            let file = self.file.clone();
            Box::pin(async move {
                tokio::task::spawn_blocking(move || {
                    file.lock().unwrap_or_else(|e| e.into_inner()).take();
                })
                .await
                .map_err(|_| MediaError::Worker)
            })
        }
    }
}

#[cfg(unix)]
pub use local::LocalFileSource;
