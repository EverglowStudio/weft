//! Native plugin admission, process supervision and fenced streaming.
//! Persistence and durable job/ingest authority belong to the caller.
#![cfg(unix)]

mod attempt;
mod calls;
mod process;

pub use attempt::Attempt;
pub use calls::ReadStream;
pub use process::{Endpoint, Executable, ExitReport, Host, PluginHandle, Registration};

use std::sync::Arc;
use weft_plugin_sdk::ConnectError;

#[derive(Debug, Clone, thiserror::Error)]
pub enum Error {
    #[error("plugin call cancelled")]
    Cancelled,
    #[error("plugin call deadline exceeded")]
    Timeout,
    #[error("plugin attempt was superseded")]
    StaleAttempt,
    #[error("plugin host or process is closing")]
    Closed,
    #[error("plugin scheduling capacity exhausted")]
    Capacity,
    #[error("invalid plugin request: {0}")]
    Invalid(&'static str),
    #[error("plugin identity or protocol does not match registration")]
    Identity,
    #[error("plugin exited unexpectedly: {0}")]
    Crashed(std::process::ExitStatus),
    #[error("plugin protocol violation: {0}")]
    Protocol(#[source] Arc<ConnectError>),
    #[error("plugin RPC failed: {0}")]
    Rpc(#[source] Arc<ConnectError>),
    #[error("plugin call cleanup failed: {0}")]
    Cleanup(#[source] Arc<Error>),
    #[error("plugin call failed and cleanup also failed")]
    CallCleanup {
        #[source]
        cause: Arc<Error>,
        cleanup: Arc<Error>,
    },
    #[error("plugin process I/O failed: {0}")]
    Io(#[source] Arc<std::io::Error>),
    #[error("plugin supervisor task stopped unexpectedly")]
    WorkerStopped,
}
impl Error {
    pub(crate) fn has_cleanup(&self) -> bool {
        matches!(self, Self::Cleanup(_) | Self::CallCleanup { .. })
    }

    pub(crate) fn is_protocol(&self) -> bool {
        let mut cause = self;
        while let Self::CallCleanup { cause: primary, .. } = cause {
            cause = primary.as_ref();
        }
        matches!(cause, Self::Protocol(_))
    }
}
impl From<ConnectError> for Error {
    fn from(value: ConnectError) -> Self {
        match value.code {
            weft_plugin_sdk::ErrorCode::DeadlineExceeded => Self::Timeout,
            weft_plugin_sdk::ErrorCode::Canceled => Self::Cancelled,
            _ => Self::Rpc(Arc::new(value)),
        }
    }
}
impl From<std::io::Error> for Error {
    fn from(value: std::io::Error) -> Self {
        Self::Io(Arc::new(value))
    }
}
fn protocol(value: ConnectError) -> Error {
    Error::Protocol(Arc::new(value))
}
