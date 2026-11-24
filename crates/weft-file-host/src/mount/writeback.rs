use super::*;
use weft_storage::items::{ItemSpaceKey, ItemVersion};
use weft_writeback::{FileReceipt, Snapshot};

/// One raw `weft-writeback` page and a conservative same-database publication fence.
/// The vector is read after the page; it is not the original receipt's vector.
#[derive(Clone, Debug)]
pub struct WritebackPage {
    pub mount_id: String,
    pub source_node_id: String,
    pub space: ItemSpaceKey,
    pub source_epoch: String,
    pub required_applied: ItemVersion,
    /// Last raw session UUID, or the input cursor for an empty page.
    pub through: String,
    /// A full page requires another request, including when it has no pending ACKs.
    pub exhausted: bool,
    pub entries: Vec<Snapshot>,
}

impl FileHost {
    /// Read at most 128 raw sessions before reading the mount's same-DB Item state.
    /// Start each sweep with an empty cursor; newly created UUIDs can sort earlier.
    pub async fn writeback_page(&self, after: String, limit: u32) -> Result<WritebackPage> {
        let mount = self.writeback_mount().await?;
        mount
            .inner
            .owned(None, move |inner| {
                async move {
                    let file_use = inner.acquire_writeback_use().await?;
                    let _order = inner.snapshots.write().await;
                    let entries = inner
                        .writeback
                        .list(after.clone(), limit, file_use.clone())?
                        .wait()
                        .await?;
                    let space = inner.options.catalog.space.clone();
                    if entries.iter().any(|entry| entry.request.space != space) {
                        return Err(weft_writeback::Error::Schema.into());
                    }
                    // Published `weft-writeback` rows and SetFile committed together on this DB.
                    // Read after list so the fence includes every returned publication.
                    let state = inner.owner.item_state(space.clone()).await?;
                    Ok(WritebackPage {
                        mount_id: inner.options.catalog.mount_id.clone(),
                        source_node_id: inner.owner.identity().to_owned(),
                        space,
                        source_epoch: state.epoch,
                        required_applied: state.applied_version,
                        through: entries
                            .last()
                            .map(|entry| entry.request.session_id.clone())
                            .unwrap_or(after),
                        exhausted: entries.len() < limit as usize,
                        entries,
                    })
                }
                .boxed()
            })
            .await
    }

    /// The caller supplies verified remote evidence; `weft-writeback` checks this exact receipt.
    /// Dropping the observer does not revoke an already-admitted acknowledgement.
    pub async fn acknowledge_writeback(
        &self,
        session_id: String,
        receipt: FileReceipt,
    ) -> Result<()> {
        let mount = self.writeback_mount().await?;
        mount
            .inner
            .owned(None, move |inner| {
                async move {
                    let file_use = inner.acquire_writeback_use().await?;
                    let _order = inner.snapshots.write().await;
                    Ok(inner
                        .writeback
                        .acknowledge(session_id, receipt, file_use.clone())?
                        .wait()
                        .await?)
                }
                .boxed()
            })
            .await
    }

    /// Retire only after `weft-writeback`'s ACK and pin checks succeed. Busy remains retryable.
    pub async fn retire_writeback(&self, session_id: String) -> Result<()> {
        let mount = self.writeback_mount().await?;
        mount
            .inner
            .owned(None, move |inner| {
                async move {
                    let file_use = inner.acquire_writeback_use().await?;
                    let _order = inner.snapshots.write().await;
                    Ok(inner
                        .writeback
                        .retire(session_id, file_use.clone())?
                        .wait()
                        .await?)
                }
                .boxed()
            })
            .await
    }

    async fn writeback_mount(&self) -> Result<Arc<MountHost>> {
        let opening = {
            let _close = self.done.lock().expect("host close");
            self.ensure_open()?;
            self.services
                .mount
                .lock()
                .expect("mount initialization")
                .clone()
                .ok_or(Error::Conflict)?
        };
        let mount = opening.await?;
        self.ensure_open()?;
        Ok(mount)
    }
}

#[cfg(test)]
mod tests;
