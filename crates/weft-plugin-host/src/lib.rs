//! Native plugin admission, process supervision and fenced streaming.
//! Persistence and durable job/ingest authority belong to the caller.
#![cfg(unix)]

mod attempt;
mod calls;
mod process;
mod progress;
mod slots;

pub use attempt::{Attempt, DataCallPolicy};
pub use calls::{DiscoveryStream, FrameStream, ReadStream};
pub use process::{
    CONTROL_TIMEOUT, CapacityHolder, Endpoint, Executable, ExitReport, ExternalSlotGuard,
    HolderCounts, Host, MAX_REGISTERED, ObservedCacheStats, PluginHandle, ProcessCapacity,
    ProcessReservation, Registration, SharedCapacityLedger,
};
pub use progress::{ProgressAvailability, ProgressReceiver, ProgressSink, ProgressUpdate};
pub use slots::FileSlotStatus;

use std::sync::Arc;
use weft_plugin_sdk::ConnectError;

#[derive(Debug, Clone, thiserror::Error)]
pub enum Error {
    #[error("plugin call cancelled")]
    Cancelled,
    /// A deadline owned by this Host elapsed.
    #[error("plugin call deadline exceeded")]
    Timeout,
    /// DeadlineExceeded received through the plugin Connect boundary.
    /// This can originate in Connect's client deadline or in its remote peer.
    #[error("remote plugin call deadline exceeded")]
    RemoteTimeout(#[source] Arc<ConnectError>),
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
    #[error("plugin call failed and progress observation also failed")]
    CallObservation {
        #[source]
        cause: Arc<Error>,
        observation: Arc<Error>,
    },
    #[error("plugin process I/O failed: {0}")]
    Io(#[source] Arc<std::io::Error>),
    #[error("plugin supervisor task stopped unexpectedly")]
    WorkerStopped,
}
impl Error {
    /// The call and its cleanup lost their transport. Confirm an actual process
    /// exit separately before deciding whether a read can be resumed.
    pub fn is_disconnected(&self) -> bool {
        use weft_plugin_sdk::ErrorCode;
        match self {
            Self::Crashed(_) => true,
            // Connect never deserializes a source from a peer. In particular a
            // provider's own Unavailable or Internal response has no local cause.
            Self::Rpc(rpc) => {
                matches!(rpc.code, ErrorCode::Unavailable | ErrorCode::Internal)
                    && rpc.source_arc().is_some()
            }
            Self::Cleanup(cleanup) => cleanup.is_disconnected(),
            Self::CallCleanup { cause, cleanup } => {
                cause.is_disconnected() && cleanup.is_disconnected()
            }
            Self::CallObservation { cause, observation } => {
                // The pinned Connect reader flattens Hyper's body error to text.
                // Both streams can break before waitpid wins. A single matching
                // business response is never evidence of a disconnect.
                let broken_body = |error: &Self| {
                    matches!(error, Self::Rpc(rpc)
                    if rpc.code == ErrorCode::Internal && rpc.message.as_deref()
                        == Some("failed to read response body: error reading a body from connection"))
                };
                if broken_body(observation) {
                    cause.is_disconnected() || broken_body(cause)
                } else {
                    cause.is_disconnected() && observation.is_disconnected()
                }
            }
            _ => false,
        }
    }

    fn is_unmarked_wire_failure(error: &ConnectError) -> bool {
        use weft_plugin_sdk::{ErrorCode, REQUEST_CAPACITY_DETAIL, REQUEST_DATA_LOSS_DETAIL};
        let detail = match error.code {
            ErrorCode::DataLoss => REQUEST_DATA_LOSS_DETAIL,
            ErrorCode::ResourceExhausted => REQUEST_CAPACITY_DETAIL,
            _ => return false,
        };
        !error.details.iter().any(|value| value.type_url == detail)
    }

    /// Whether this call's failure requires the host to retire its plugin instance.
    pub fn requires_quarantine(&self) -> bool {
        match self {
            Self::Cleanup(_) | Self::CallCleanup { .. } => true,
            Self::CallObservation { cause, observation } => {
                cause.requires_quarantine() || observation.requires_quarantine()
            }
            Self::Rpc(error) | Self::RemoteTimeout(error) => {
                self.is_protocol()
                    || error
                        .details
                        .iter()
                        .any(|d| d.type_url == weft_plugin_sdk::PROVIDER_FAILURE_DETAIL)
            }
            _ => self.is_protocol(),
        }
    }

    pub fn has_cleanup(&self) -> bool {
        match self {
            Self::Cleanup(_) | Self::CallCleanup { .. } => true,
            Self::CallObservation { cause, observation } => {
                cause.has_cleanup() || observation.has_cleanup()
            }
            _ => false,
        }
    }

    pub fn is_protocol(&self) -> bool {
        match self {
            Self::Protocol(_) => true,
            Self::Rpc(error) => Self::is_unmarked_wire_failure(error),
            Self::Cleanup(cleanup) => cleanup.is_protocol(),
            Self::CallCleanup { cause, cleanup } => cause.is_protocol() || cleanup.is_protocol(),
            Self::CallObservation { cause, observation } => {
                cause.is_protocol() || observation.is_protocol()
            }
            _ => false,
        }
    }
}
impl From<ConnectError> for Error {
    fn from(value: ConnectError) -> Self {
        match value.code {
            weft_plugin_sdk::ErrorCode::DeadlineExceeded => Self::RemoteTimeout(Arc::new(value)),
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

#[cfg(test)]
mod tests {
    use super::*;
    use weft_plugin_sdk::ErrorCode;

    #[test]
    fn remote_timeout_retains_the_complete_connect_error_with_fixed_display() {
        let mut original = ConnectError::deadline_exceeded("synthetic private upstream body")
            .with_source(std::io::Error::other("synthetic local transport cause"))
            .with_http_status(ErrorCode::Unavailable.http_status())
            .with_detail(connectrpc::ErrorDetail {
                type_url: "fixture.timeout".into(),
                value: Some("AQ".into()),
                debug: None,
            });
        original
            .response_headers_mut()
            .insert("x-fixture-header", "header-value".parse().unwrap());
        original
            .trailers_mut()
            .insert("x-fixture-trailer", "trailer-value".parse().unwrap());
        let expected = original.clone();
        let error = Error::from(original);
        let Error::RemoteTimeout(retained) = &error else {
            panic!("Connect deadline must retain its typed origin");
        };
        assert_eq!(retained.code, expected.code);
        assert_eq!(retained.message, expected.message);
        assert_eq!(retained.details.len(), 1);
        assert_eq!(retained.details[0].type_url, expected.details[0].type_url);
        assert_eq!(retained.details[0].value, expected.details[0].value);
        assert_eq!(retained.details[0].debug, expected.details[0].debug);
        assert_eq!(retained.http_status(), expected.http_status());
        assert_eq!(retained.response_headers(), expected.response_headers());
        assert_eq!(retained.trailers(), expected.trailers());
        assert!(Arc::ptr_eq(
            &retained.source_arc().unwrap(),
            &expected.source_arc().unwrap()
        ));
        assert!(std::error::Error::source(&error).is_some());
        assert_eq!(error.to_string(), "remote plugin call deadline exceeded");
        let Error::RemoteTimeout(cloned) = error.clone() else {
            unreachable!()
        };
        assert!(Arc::ptr_eq(retained, &cloned));
        assert!(std::error::Error::source(&Error::Timeout).is_none());
        assert_eq!(Error::Timeout.to_string(), "plugin call deadline exceeded");
    }

    #[test]
    fn remote_timeout_keeps_local_timeout_cleanup_and_protocol_policy() {
        for timeout in [
            Error::Timeout,
            Error::from(ConnectError::deadline_exceeded("synthetic deadline")),
        ] {
            assert!(!timeout.has_cleanup());
            assert!(!timeout.is_protocol());
            let observed = Error::CallObservation {
                cause: Arc::new(timeout.clone()),
                observation: Arc::new(timeout.clone()),
            };
            assert!(!observed.has_cleanup());
            assert!(!observed.is_protocol());
            for failed_cleanup in [
                Error::Cleanup(Arc::new(timeout.clone())),
                Error::CallCleanup {
                    cause: Arc::new(observed),
                    cleanup: Arc::new(timeout),
                },
            ] {
                assert!(failed_cleanup.has_cleanup());
                assert!(!failed_cleanup.is_protocol());
            }
        }
        assert!(matches!(
            Error::from(ConnectError::canceled("synthetic cancellation")),
            Error::Cancelled
        ));
        for code in [
            ErrorCode::DataLoss,
            ErrorCode::ResourceExhausted,
            ErrorCode::Unavailable,
        ] {
            assert!(matches!(
                Error::from(ConnectError::new(code, "synthetic RPC")),
                Error::Rpc(error) if error.code == code
            ));
        }
    }

    #[test]
    fn unmarked_wire_data_loss_and_resource_exhausted_are_protocol_violations() {
        use weft_plugin_sdk::{
            ErrorDetail, REQUEST_CAPACITY_DETAIL, REQUEST_DATA_LOSS_DETAIL, RequestCapacity,
            RequestDataLoss,
        };

        for unmarked in [
            Error::from(ConnectError::data_loss("malformed wire frame")),
            Error::from(ConnectError::resource_exhausted("oversized wire frame")),
        ] {
            assert!(unmarked.is_protocol());
            assert!(unmarked.requires_quarantine());
            let wrapped = Error::CallCleanup {
                cause: Arc::new(unmarked.clone()),
                cleanup: Arc::new(Error::Timeout),
            };
            assert!(wrapped.is_protocol());
            assert!(wrapped.has_cleanup());
            assert!(wrapped.requires_quarantine());
            let in_cleanup = Error::CallCleanup {
                cause: Arc::new(Error::Cancelled),
                cleanup: Arc::new(unmarked),
            };
            assert!(in_cleanup.is_protocol());
        }

        let marked_data_loss = Error::from(ConnectError::data_loss("source corrupt").with_detail(
            ErrorDetail::from_message(REQUEST_DATA_LOSS_DETAIL, &RequestDataLoss::default()),
        ));
        let marked_capacity = Error::from(
            ConnectError::resource_exhausted("provider busy").with_detail(
                ErrorDetail::from_message(REQUEST_CAPACITY_DETAIL, &RequestCapacity::default()),
            ),
        );
        for marked in [marked_data_loss, marked_capacity] {
            assert!(!marked.is_protocol());
            assert!(!marked.requires_quarantine());
        }
    }

    #[test]
    fn retained_worker_error_is_terminal_without_becoming_a_wire_error() {
        use weft_plugin_sdk::{
            ErrorDetail, PROVIDER_FAILURE_DETAIL, ProviderFailure, REQUEST_CAPACITY_DETAIL,
            RequestCapacity,
        };
        let refusal = ConnectError::resource_exhausted("synthetic quota").with_detail(
            ErrorDetail::from_message(REQUEST_CAPACITY_DETAIL, &RequestCapacity::default()),
        );
        assert!(!Error::from(refusal.clone()).requires_quarantine());
        let retained = Error::from(refusal.with_detail(ErrorDetail::from_message(
            PROVIDER_FAILURE_DETAIL,
            &ProviderFailure::default(),
        )));
        assert!(retained.requires_quarantine());
        assert!(!retained.is_protocol());
        assert!(!retained.has_cleanup());
        let observed = Error::CallObservation {
            cause: Arc::new(retained),
            observation: Arc::new(Error::Timeout),
        };
        assert!(observed.requires_quarantine());
        assert!(!observed.is_protocol());
    }
}
