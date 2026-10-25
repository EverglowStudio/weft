use crate::{ArchiveError, ArchiveResult};
use tokio::sync::oneshot;
use weft_media::{CancellationToken, MediaError};

/// Dropping a task/wait requests cancellation. The detached worker retains all
/// leases until I/O/decoder cleanup completes, even when the receiver disappears.
pub struct ArchiveTask<T> {
    pub(crate) receive: Option<oneshot::Receiver<ArchiveResult<T>>>,
    pub(crate) cancel: CancellationToken,
    pub(crate) cancel_on_drop: bool,
}

impl<T> ArchiveTask<T> {
    pub fn cancel(&self) {
        self.cancel.cancel();
    }

    pub async fn wait(mut self) -> ArchiveResult<T> {
        let result = self
            .receive
            .take()
            .ok_or(ArchiveError::Worker)?
            .await
            .map_err(|_| ArchiveError::Worker)?;
        // Preserve a genuine source/decoder failure even if `weft-media` cancelled all
        // leases while recording that failure. Cancellation only fences success.
        let value = result?;
        if self.cancel.is_cancelled() {
            return Err(MediaError::Cancelled.into());
        }
        self.cancel_on_drop = false;
        Ok(value)
    }
}

impl<T> Drop for ArchiveTask<T> {
    fn drop(&mut self) {
        if self.cancel_on_drop {
            self.cancel.cancel();
        }
    }
}
