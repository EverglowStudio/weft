pub use weft_core::proto::weft::v1::CounterSnapshot;
use weft_core::{ConnectError, ErrorCode};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UiPhase {
    Connecting,
    Ready,
    Reconnecting,
    Disconnected,
    Closed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UiOutcome {
    Idle,
    Success,
    Failure,
    OutcomeUnknown,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{code}: {message}")]
pub struct UiError {
    pub code: String,
    pub message: String,
}

impl UiError {
    pub(crate) fn new(code: &str, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
        }
    }
    pub(crate) fn closed() -> Self {
        Self::new("Closed", "UI session is closed")
    }
    pub(crate) fn cancelled() -> Self {
        Self::new("Cancelled", "command cancelled")
    }
    pub(crate) fn unknown(message: impl Into<String>) -> Self {
        Self::new("OutcomeUnknown", message)
    }
    pub(crate) fn write(error: ConnectError) -> Self {
        if matches!(
            error.code,
            ErrorCode::Unavailable | ErrorCode::DeadlineExceeded | ErrorCode::Canceled
        ) {
            Self::unknown(error.to_string())
        } else {
            error.into()
        }
    }
}

impl From<ConnectError> for UiError {
    fn from(error: ConnectError) -> Self {
        let code = match error.code {
            ErrorCode::InvalidArgument | ErrorCode::OutOfRange => "InvalidArgument",
            ErrorCode::AlreadyExists | ErrorCode::Aborted => "Conflict",
            ErrorCode::ResourceExhausted => "ResourceExhausted",
            ErrorCode::DeadlineExceeded => "DeadlineExceeded",
            ErrorCode::Canceled => "Cancelled",
            ErrorCode::FailedPrecondition => "Closed",
            ErrorCode::Unavailable => "Unavailable",
            _ => "Internal",
        };
        Self::new(code, error.to_string())
    }
}

#[derive(Clone, Debug)]
pub struct UiState {
    pub sequence: u64,
    pub connection_request: u64,
    pub phase: UiPhase,
    pub target: String,
    pub needs_connection: bool,
    pub snapshot: Option<CounterSnapshot>,
    pub pending: u32,
    pub update_count: u64,
    pub error: Option<UiError>,
    pub echo: Vec<u8>,
    pub last_command_id: String,
    pub last_outcome: UiOutcome,
}

impl UiState {
    pub(crate) fn initial(target: String) -> Self {
        Self {
            sequence: 1,
            connection_request: 1,
            phase: UiPhase::Connecting,
            target,
            needs_connection: true,
            snapshot: None,
            pending: 0,
            update_count: 0,
            error: None,
            echo: Vec::new(),
            last_command_id: String::new(),
            last_outcome: UiOutcome::Idle,
        }
    }
    /// Revisions are ordered only within one database identity; only the first watch snapshot on a new connection can confirm a database change.
    pub(crate) fn merge_snapshot(&mut self, next: CounterSnapshot, authoritative: bool) {
        if let Some(current) = &self.snapshot {
            if current.owner_id == next.owner_id {
                if next.revision <= current.revision {
                    return;
                }
            } else if !authoritative {
                return;
            }
        }
        self.snapshot = Some(next);
        self.update_count += 1;
    }
}
