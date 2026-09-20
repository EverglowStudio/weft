use crate::{Error, FileHost, Result};
use weft_core::items::{GetItem, ItemSpaceKey, LocalFileStatus};

pub const MAX_READ_BYTES: u32 = 256 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadChunk {
    pub item_id: String,
    pub hash: String,
    pub offset: u64,
    pub bytes: Vec<u8>,
    pub eof: bool,
}

impl FileHost {
    /// Read a bounded verified slice from one immutable CAS revision. No download
    /// is started. Every call rechecks the Item's current metadata and local Ready fact.
    pub async fn read_item(
        &self,
        space: ItemSpaceKey,
        item_id: String,
        offset: u64,
        length: u32,
    ) -> Result<ReadChunk> {
        let task = {
            // The same gate prevents close from passing the read drain before admission.
            let _gate = self.done.lock().expect("host close");
            self.ensure_open()?;
            if let Some(error) = self.services.read_failure.borrow().clone() {
                return Err(error);
            }
            let permit = self
                .services
                .read_slots
                .clone()
                .try_acquire_owned()
                .map_err(|_| {
                    weft_core::ConnectError::resource_exhausted("file host read capacity")
                })?;
            let owner = self.owner();
            let files = self.files();
            let worker = tokio::spawn(async move {
                let _permit = permit;
                read(owner, files, space, item_id, offset, length).await
            });
            let failure = self.services.read_failure.clone();
            let slots = self.services.read_slots.clone();
            self.services.read_tasks.spawn(async move {
                let result = match worker.await {
                    Ok(result) => result,
                    Err(error) => Err(error.into()),
                };
                if let Err(error) = &result
                    && fatal_read(error)
                {
                    failure.send_if_modified(|first| {
                        if first.is_some() {
                            return false;
                        }
                        *first = Some(error.clone());
                        true
                    });
                    slots.close();
                }
                result
            })
        };
        task.await?
    }

    pub(crate) async fn read_failure(&self) -> Error {
        let mut failure = self.services.read_failure.subscribe();
        loop {
            if let Some(error) = failure.borrow_and_update().clone() {
                return error;
            }
            if failure.changed().await.is_err() {
                return Error::Closed;
            }
        }
    }
}

fn fatal_read(error: &Error) -> bool {
    use weft_core::managed_files::ManagedFileError;
    match error {
        Error::Worker(_) => true,
        Error::Files(error) => !matches!(
            error.as_ref(),
            ManagedFileError::Closed | ManagedFileError::Capacity
        ),
        _ => false,
    }
}

async fn read(
    owner: std::sync::Arc<weft_core::service::Owner>,
    files: std::sync::Arc<weft_core::managed_files::ManagedFiles>,
    space: ItemSpaceKey,
    item_id: String,
    offset: u64,
    length: u32,
) -> Result<ReadChunk> {
    if length > MAX_READ_BYTES {
        return Err(Error::Invalid("read exceeds 256 KiB"));
    }
    let request = GetItem {
        space,
        item_id: item_id.clone(),
    };
    let metadata = owner.item_get_file_meta(request.clone()).await?;
    let state = owner
        .item_file_state(request.space, request.item_id)
        .await?;
    if state.status != LocalFileStatus::Ready
        || state.hash != metadata.hash
        || state.verified_bytes != metadata.size
    {
        return Err(weft_core::ConnectError::failed_precondition(
            "file revision is not locally Ready",
        )
        .into());
    }
    let end = offset
        .checked_add(u64::from(length))
        .ok_or(Error::Invalid("read range overflow"))?;
    if end > metadata.size {
        return Err(Error::Invalid("read range exceeds file"));
    }
    let mut reader = files.open_reader(&metadata.hash).await?;
    if reader.manifest().size != metadata.size {
        return Err(Error::Invalid("CAS metadata differs"));
    }
    let bytes = tokio::task::spawn_blocking(move || -> Result<Vec<u8>> {
        let mut bytes = Vec::with_capacity(length as usize);
        let mut at = offset;
        while at < end {
            let part = reader.read_at(at, end)?;
            if part.is_empty() {
                return Err(Error::Invalid("CAS range made no progress"));
            }
            at += part.len() as u64;
            bytes.extend_from_slice(&part);
        }
        Ok(bytes)
    })
    .await??;
    Ok(ReadChunk {
        item_id,
        hash: metadata.hash,
        offset,
        eof: end == metadata.size,
        bytes,
    })
}
