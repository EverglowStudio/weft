use crate::{Error, Result};
use tokio::sync::oneshot;

/// An observer of already accepted work. Dropping this handle never aborts the
/// syscall or callback. The publisher retains them until explicit close drains.
pub struct Task<T> {
    pub(crate) receive: oneshot::Receiver<Result<T>>,
}

impl<T> Task<T> {
    pub async fn wait(self) -> Result<T> {
        self.receive.await.map_err(|_| Error::ReplyLost)?
    }
}
