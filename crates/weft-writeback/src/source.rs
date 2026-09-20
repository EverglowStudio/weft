use crate::{Error, Result};
use bytes::Bytes;
use weft_core::{
    CancellationToken,
    files::{FileReader, Manifest},
};
use weft_file_cache::{CacheReader, Priority};

/// A pinned immutable open version. Hydration copies bounded verified slices
/// into the private work file and releases each cache buffer before close.
pub struct Source {
    manifest: Manifest,
    reader: Reader,
}

enum Reader {
    Local(Option<FileReader>),
    Cached(CacheReader),
}

impl Source {
    pub fn local(reader: FileReader) -> Self {
        Self {
            manifest: reader.manifest().clone(),
            reader: Reader::Local(Some(reader)),
        }
    }

    pub fn cached(reader: CacheReader) -> Self {
        Self {
            manifest: reader.manifest().clone(),
            reader: Reader::Cached(reader),
        }
    }

    pub fn manifest(&self) -> &Manifest {
        &self.manifest
    }

    pub(crate) async fn read(
        &mut self,
        start: u64,
        end: u64,
        stop: &CancellationToken,
    ) -> Result<Bytes> {
        if stop.is_cancelled() {
            return Err(Error::Cancelled);
        }
        match &mut self.reader {
            Reader::Local(slot) => {
                let mut reader = slot.take().ok_or(Error::WorkerLost)?;
                let (reader, result) = tokio::task::spawn_blocking(move || {
                    let result = reader.read_at(start, end);
                    (reader, result)
                })
                .await?;
                *slot = Some(reader);
                Ok(result?)
            }
            Reader::Cached(reader) => {
                let buffer = reader
                    .read_at(start, end, Priority::Foreground, stop.clone())?
                    .wait()
                    .await?;
                let bytes = Bytes::copy_from_slice(buffer.as_slice());
                drop(buffer);
                Ok(bytes)
            }
        }
    }

    pub(crate) async fn close(self) -> Result<()> {
        match self.reader {
            Reader::Local(_) => Ok(()),
            Reader::Cached(reader) => {
                reader.close().await?;
                Ok(())
            }
        }
    }
}
