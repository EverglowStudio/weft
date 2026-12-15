use weft_core::{ConnectError, ErrorCode};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UiPhase {
    Connecting,
    Ready,
    Reconnecting,
    Disconnected,
    Closed,
}

#[cfg_attr(test, derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{code}: {message}")]
pub struct UiError {
    pub code: String,
    pub message: String,
}

impl UiError {
    /// Construct a UI error using an application-visible code and message.
    pub fn new(code: &str, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
        }
    }
    /// The session no longer accepts commands.
    pub fn closed() -> Self {
        Self::new("Closed", "UI session is closed")
    }
    /// Cancellation with no uncertain write outcome.
    pub fn cancelled() -> Self {
        Self::new("Cancelled", "command cancelled")
    }
    /// A write may have committed; the caller must not automatically resend it.
    pub fn unknown(message: impl Into<String>) -> Self {
        Self::new("OutcomeUnknown", message)
    }
    /// Preserve uncertain write outcomes across cancellation, timeout, or transport failure.
    pub fn write(error: ConnectError) -> Self {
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
            ErrorCode::FailedPrecondition => "FailedPrecondition",
            ErrorCode::NotFound => "NotFound",
            ErrorCode::PermissionDenied => "PermissionDenied",
            ErrorCode::Unauthenticated => "Unauthenticated",
            ErrorCode::Unavailable => "Unavailable",
            _ => "Internal",
        };
        Self::new(code, error.to_string())
    }
}
