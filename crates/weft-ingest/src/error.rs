use crate::jobs::{FailureKind, JobError, JobFailure};
use std::sync::Arc;
use weft_core::{files::FileError, managed_files::ManagedFileError};
use weft_storage::items::ItemError;

#[derive(Clone, Debug, thiserror::Error)]
pub enum Error {
    #[error("ingest runtime is closing")]
    Closed,
    #[error("ingest writer epoch is fenced")]
    Fenced,
    #[error("provider process exited after a recoverable read checkpoint")]
    ProviderLost,
    #[error("ingest attempt was interrupted")]
    Cancelled,
    #[error("ingest transfer was handed off to a replacement host")]
    HandedOff,
    #[error("ingest scheduling or staging budget exhausted")]
    Capacity,
    #[error("download admission declined before claim")]
    DownloadAdmission(#[source] Arc<weft_core::ConnectError>),
    #[error("invalid ingest configuration: {0}")]
    Invalid(&'static str),
    #[error("ingest source or verified content changed")]
    SourceChanged,
    #[error(transparent)]
    Job(JobError),
    #[error(transparent)]
    Item(ItemError),
    #[error("provider operation failed")]
    Provider(#[from] weft_plugin_host::Error),
    #[error("ingest filesystem operation failed")]
    Io(#[source] Arc<std::io::Error>),
    #[error("ingest CAS operation failed")]
    Cas(#[source] Arc<ManagedFileError>),
    #[error("ingest worker stopped unexpectedly")]
    Worker(#[source] Arc<tokio::task::JoinError>),
    #[error("ingest storage operation failed")]
    Storage(#[source] weft_storage::StoreError),
    #[error("ingest context preparation failed")]
    ContextPreparation(#[source] Arc<weft_core::ConnectError>),
    #[error("ingest completion notification failed")]
    Completion(#[source] Arc<weft_core::ConnectError>),
    #[error("ingest failed and cleanup also failed")]
    Cleanup {
        #[source]
        cause: Arc<Error>,
        cleanup: Arc<Error>,
    },
}

pub type Result<T> = std::result::Result<T, Error>;

pub(crate) enum FileFailure {
    Retry(FailureKind),
    Record(FailureKind),
    Abort,
}

/// Classify a failure already attributed to one file by the transferring host.
pub fn target_failure_kind(code: weft_plugin_sdk::ErrorCode) -> Option<FailureKind> {
    use weft_plugin_sdk::ErrorCode;
    match code {
        ErrorCode::Unavailable => Some(FailureKind::Route),
        ErrorCode::DeadlineExceeded | ErrorCode::NotFound | ErrorCode::PermissionDenied => {
            Some(FailureKind::Provider)
        }
        ErrorCode::Aborted | ErrorCode::DataLoss | ErrorCode::FailedPrecondition => {
            Some(FailureKind::SourceChanged)
        }
        ErrorCode::ResourceExhausted | ErrorCode::OutOfRange => Some(FailureKind::Capacity),
        _ => None,
    }
}

fn provider_requests_wait(rpc: &weft_plugin_sdk::ConnectError) -> bool {
    // Only an empty field or explicit zero seconds permits a local retry.
    // Leave HTTP dates and oversized delays to the scheduler and its clock.
    [rpc.response_headers(), rpc.trailers()]
        .into_iter()
        .flat_map(|fields| fields.get_all("retry-after"))
        .filter_map(|field| field.to_str().ok())
        .any(|value| value.trim().bytes().any(|byte| byte != b'0'))
}

/// Determine whether the provider call failed independently of the account,
/// transport and plugin instance. Both local and paired workers use this boundary.
/// A server wait belongs to the job. Keep its original RPC for the scheduler.
pub fn provider_file_failure(
    error: &weft_plugin_host::Error,
) -> Option<(weft_plugin_sdk::ErrorCode, FailureKind)> {
    use weft_plugin_host::Error as Host;
    use weft_plugin_sdk::{ErrorCode, is_target_permission_denied};
    let code = match error {
        Host::Rpc(rpc) | Host::RemoteTimeout(rpc) if provider_requests_wait(rpc) => return None,
        Host::RemoteTimeout(_) | Host::Timeout => ErrorCode::DeadlineExceeded,
        Host::Rpc(rpc) if !error.requires_quarantine() => {
            if rpc.code == ErrorCode::PermissionDenied && !is_target_permission_denied(rpc) {
                return None;
            }
            rpc.code
        }
        _ => return None,
    };
    target_failure_kind(code).map(|kind| (code, kind))
}

impl From<JobError> for Error {
    fn from(value: JobError) -> Self {
        match value {
            JobError::Fenced => Self::Fenced,
            other => Self::Job(other),
        }
    }
}
impl From<ItemError> for Error {
    fn from(value: ItemError) -> Self {
        match value {
            ItemError::Fenced => Self::Fenced,
            other => Self::Item(other),
        }
    }
}
impl From<weft_storage::StoreError> for Error {
    fn from(value: weft_storage::StoreError) -> Self {
        match value {
            weft_storage::StoreError::Fenced => Self::Fenced,
            other => Self::Storage(other),
        }
    }
}
impl From<std::io::Error> for Error {
    fn from(value: std::io::Error) -> Self {
        Self::Io(Arc::new(value))
    }
}
impl From<ManagedFileError> for Error {
    fn from(value: ManagedFileError) -> Self {
        match value {
            ManagedFileError::File(FileError::Fenced) => Self::Fenced,
            other => Self::Cas(Arc::new(other)),
        }
    }
}
impl From<tokio::task::JoinError> for Error {
    fn from(value: tokio::task::JoinError) -> Self {
        Self::Worker(Arc::new(value))
    }
}

impl Error {
    /// A provider call failure alone. The caller must separately confirm that
    /// the job was durably settled. Host, observation and cleanup faults stay fatal.
    pub fn is_provider_failure(&self) -> bool {
        use weft_plugin_host::Error as Host;
        match self {
            Self::Provider(error @ (Host::Rpc(_) | Host::RemoteTimeout(_) | Host::Timeout)) => {
                !error.requires_quarantine() && !error.is_disconnected()
            }
            // A stream can replay its exact terminal RPC result when joined.
            // Distinct errors (even with identical wire codes) are never a replay.
            Self::Cleanup { cause, cleanup } => match (cause.as_ref(), cleanup.as_ref()) {
                // A local timeout has no RPC allocation. Only a Read that
                // already joined its worker can share one terminal error.
                (Self::Provider(Host::Timeout), Self::Provider(Host::Timeout)) => {
                    Arc::ptr_eq(cause, cleanup)
                }
                (Self::Provider(Host::Rpc(a)), Self::Provider(Host::Rpc(b)))
                | (
                    Self::Provider(Host::RemoteTimeout(a)),
                    Self::Provider(Host::RemoteTimeout(b)),
                ) => Arc::ptr_eq(a, b) && cause.is_provider_failure(),
                _ => false,
            },
            _ => false,
        }
    }

    /// Stop scheduling the batch without interrupting already admitted work.
    /// The terminal RPC may also be returned by its own stream join. A second,
    /// independent cleanup or protocol failure still demands cancellation.
    pub(crate) fn provider_wait(&self) -> bool {
        self.wait_rpc().is_some()
    }

    fn wait_rpc(&self) -> Option<&weft_plugin_sdk::ConnectError> {
        use weft_plugin_host::Error as Host;
        if !self.is_provider_failure() {
            return None;
        }
        let cause = match self {
            Self::Cleanup { cause, .. } => cause.as_ref(),
            other => other,
        };
        match cause {
            Self::Provider(Host::Rpc(rpc) | Host::RemoteTimeout(rpc))
                if provider_requests_wait(rpc) =>
            {
                Some(rpc)
            }
            _ => None,
        }
    }

    /// Both data calls have drained independently. Preserve the primary refusal
    /// and all wait fields for the scheduler, which owns the clock for HTTP dates.
    /// A real observation, cleanup or protocol fault must still fail shutdown.
    pub(crate) fn concurrent_wait(&self, sibling: &Self) -> Option<Self> {
        let mut primary = self.wait_rpc()?.clone();
        let other = sibling.wait_rpc()?;
        for value in other.response_headers().get_all("retry-after") {
            primary
                .response_headers_mut()
                .try_append("retry-after", value.clone())
                .ok()?;
        }
        for value in other.trailers().get_all("retry-after") {
            primary
                .trailers_mut()
                .try_append("retry-after", value.clone())
                .ok()?;
        }
        Some(Self::Provider(primary.into()))
    }

    /// Called only after a single file's RPC and disk writer have drained.
    /// A failure of the job, process or storage never becomes a target retry.
    pub(crate) fn file_failure(&self) -> FileFailure {
        use weft_plugin_host::Error as Host;
        use weft_plugin_sdk::ErrorCode;
        match self {
            Self::Provider(error) => match provider_file_failure(error) {
                Some((ErrorCode::Unavailable | ErrorCode::DeadlineExceeded, kind)) => {
                    FileFailure::Retry(kind)
                }
                Some((_, kind)) => FileFailure::Record(kind),
                None => FileFailure::Abort,
            },
            // An unqualified SourceChanged can be a local CAS or writer
            // mismatch. Never bury it behind a sibling's recorded refusal.
            Self::Job(JobError::SourceChanged) => FileFailure::Record(FailureKind::SourceChanged),
            Self::Job(JobError::FileSizeLimit { .. }) => FileFailure::Record(FailureKind::Capacity),
            Self::Cleanup { cause, cleanup } => {
                // Retrying the file cannot repair an independent failed drain.
                if matches!(
                    (cause.as_ref(), cleanup.as_ref()),
                    (Self::Provider(Host::Timeout), Self::Provider(Host::Timeout))
                ) && !Arc::ptr_eq(cause, cleanup)
                {
                    return FileFailure::Abort;
                }
                match (cause.file_failure(), cleanup.file_failure()) {
                    (FileFailure::Abort, _) | (_, FileFailure::Abort) => FileFailure::Abort,
                    (FileFailure::Retry(kind), FileFailure::Retry(_)) => FileFailure::Retry(kind),
                    (FileFailure::Record(kind) | FileFailure::Retry(kind), _) => {
                        FileFailure::Record(kind)
                    }
                }
            }
            _ => FileFailure::Abort,
        }
    }

    /// Only a lost call can be attributed to a subsequently confirmed process
    /// exit. A sibling's crash cannot turn an explicit RPC refusal into a retry.
    pub(crate) fn provider_disconnected(&self) -> bool {
        match self {
            Self::Provider(error) => error.is_disconnected(),
            Self::Cleanup { cause, cleanup } => {
                cause.provider_disconnected() && cleanup.provider_disconnected()
            }
            _ => false,
        }
    }

    pub(crate) fn interrupted(&self) -> bool {
        matches!(
            self,
            Self::Cancelled
                | Self::HandedOff
                | Self::ProviderLost
                | Self::Closed
                | Self::Fenced
                | Self::Job(JobError::LeaseLost | JobError::Fenced)
                | Self::Provider(
                    weft_plugin_host::Error::Cancelled | weft_plugin_host::Error::StaleAttempt
                )
        ) || matches!(self, Self::DownloadAdmission(error) if error.code == weft_core::ErrorCode::ResourceExhausted)
            || matches!(self, Self::ContextPreparation(error) if error.code == weft_core::ErrorCode::Canceled)
            || matches!(self, Self::Cas(error) if matches!(error.as_ref(), ManagedFileError::File(FileError::Cancelled | FileError::Fenced)))
    }

    pub(crate) fn combine(cause: Self, cleanup: Self) -> Self {
        Self::Cleanup {
            cause: Arc::new(cause),
            cleanup: Arc::new(cleanup),
        }
    }

    /// Keep categories and bounded local root causes queryable. Provider text
    /// is untrusted and may echo a credential; only its wire code is persisted.
    pub(crate) fn failure(&self) -> JobFailure {
        use weft_plugin_host::Error as HostError;
        let (kind, detail) = match self {
            Self::ContextPreparation(error) => {
                let kind = match error.code {
                    weft_core::ErrorCode::Unauthenticated
                    | weft_core::ErrorCode::PermissionDenied => FailureKind::Authentication,
                    weft_core::ErrorCode::Unavailable => FailureKind::Route,
                    _ => FailureKind::Protocol,
                };
                (
                    kind,
                    format!("context preparation Connect code: {:?}", error.code),
                )
            }
            Self::Provider(HostError::Rpc(error)) => {
                let kind = match error.code {
                    weft_plugin_sdk::ErrorCode::PermissionDenied
                        if weft_plugin_sdk::is_target_permission_denied(error) =>
                    {
                        FailureKind::Provider
                    }
                    weft_plugin_sdk::ErrorCode::Unauthenticated
                    | weft_plugin_sdk::ErrorCode::PermissionDenied => FailureKind::Authentication,
                    weft_plugin_sdk::ErrorCode::Unavailable => FailureKind::Route,
                    _ => FailureKind::Provider,
                };
                (kind, format!("provider Connect code: {:?}", error.code))
            }
            Self::Provider(HostError::Protocol(_)) => (
                FailureKind::Protocol,
                "provider protocol validation failed".into(),
            ),
            Self::Provider(HostError::Cleanup(error)) => {
                let root = Self::Provider(error.as_ref().clone()).failure();
                (
                    root.kind,
                    format!("provider cleanup failed: {}", root.detail),
                )
            }
            Self::Provider(HostError::CallCleanup { cause, cleanup }) => {
                let cause = Self::Provider(cause.as_ref().clone()).failure();
                let cleanup = Self::Provider(cleanup.as_ref().clone()).failure();
                // Keep both categories ahead of the bounded diagnostic text.
                let detail = format!(
                    "provider call failed ({:?}); cleanup failed ({:?}): {}; cleanup: {}",
                    cause.kind, cleanup.kind, cause.detail, cleanup.detail,
                );
                (cause.kind, detail)
            }
            Self::Provider(HostError::CallObservation { cause, observation }) => {
                let cause = Self::Provider(cause.as_ref().clone()).failure();
                let observation = Self::Provider(observation.as_ref().clone()).failure();
                let detail = format!(
                    "provider call failed ({:?}); observation failed ({:?}): {}; observation: {}",
                    cause.kind, observation.kind, cause.detail, observation.detail,
                );
                (cause.kind, detail)
            }
            Self::Provider(error) => (FailureKind::Provider, format!("{error}")),
            Self::SourceChanged | Self::Job(JobError::SourceChanged) => {
                (FailureKind::SourceChanged, self.to_string())
            }
            Self::Io(error) => (
                FailureKind::Disk,
                format!(
                    "filesystem kind {:?}, OS code {:?}",
                    error.kind(),
                    error.raw_os_error()
                ),
            ),
            Self::Cas(error) => (FailureKind::Disk, error.to_string()),
            Self::Item(_) | Self::Job(JobError::Item(_)) => (FailureKind::Item, self.to_string()),
            Self::Job(JobError::Database(_)) | Self::Storage(_) => {
                (FailureKind::Database, self.to_string())
            }
            Self::Capacity | Self::Job(JobError::Capacity | JobError::FileSizeLimit { .. }) => {
                (FailureKind::Capacity, self.to_string())
            }
            Self::Job(JobError::Cleanup { primary, cleanup }) => {
                let cause = Self::Job(primary.as_ref().clone()).failure();
                let cleanup = Self::Job(cleanup.as_ref().clone()).failure();
                (
                    cause.kind,
                    format!("{}; cleanup: {}", cause.detail, cleanup.detail),
                )
            }
            Self::Cleanup { cause, cleanup } => {
                let cause = cause.failure();
                let cleanup = cleanup.failure();
                (
                    cause.kind,
                    format!("{}; cleanup: {}", cause.detail, cleanup.detail),
                )
            }
            _ => (FailureKind::Worker, self.to_string()),
        };
        let mut detail = detail;
        while detail.len() > 4096 {
            detail.pop();
        }
        JobFailure {
            kind,
            operation: "ingest".into(),
            detail,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_after_survives_terminal_replay_and_independent_cleanup() {
        use weft_plugin_host::Error as Host;
        use weft_plugin_sdk::ConnectError;

        for mut rpc in [
            ConnectError::unavailable("temporary refusal"),
            ConnectError::deadline_exceeded("remote deadline"),
        ] {
            rpc.response_headers_mut()
                .insert("retry-after", "000".parse().unwrap());
            let ordinary = Error::Provider(Host::from(rpc.clone()));
            assert!(matches!(ordinary.file_failure(), FileFailure::Retry(_)));
            rpc.trailers_mut()
                .append("retry-after", "0".parse().unwrap());
            rpc.trailers_mut()
                .append("retry-after", "18446744073709551616".parse().unwrap());
            let host = Host::from(rpc);
            assert_eq!(provider_file_failure(&host), None);
            let wait = Error::Provider(host);
            let replay = Error::combine(wait.clone(), wait.clone());
            assert!(replay.is_provider_failure());
            assert!(matches!(replay.file_failure(), FileFailure::Abort));

            let denied = Error::Provider(Host::from(ConnectError::unauthenticated("denied")));
            let combined = Error::combine(denied, wait.clone());
            assert_eq!(combined.failure().kind, FailureKind::Authentication);
            assert!(matches!(combined.file_failure(), FileFailure::Abort));

            for error in [
                Error::combine(ordinary.clone(), wait.clone()),
                Error::combine(wait.clone(), ordinary),
                Error::combine(wait, Error::Provider(Host::Timeout)),
            ] {
                assert!(!error.is_provider_failure());
                assert!(matches!(error.file_failure(), FileFailure::Abort));
            }
        }
    }

    #[test]
    fn exit_recovery_requires_loss_of_the_call_and_all_cleanup_branches() {
        use std::{io, os::unix::process::ExitStatusExt, process::ExitStatus};
        use weft_plugin_host::Error as Host;
        use weft_plugin_sdk::ConnectError;

        let crash = Host::Crashed(ExitStatus::from_raw(42 << 8));
        let refused = Host::from(ConnectError::unavailable_from_transport(
            "connect",
            io::Error::from(io::ErrorKind::ConnectionRefused),
        ));
        let body = ConnectError::internal(
            "failed to read response body: error reading a body from connection",
        );
        let lost = |cause: Host, observation: Host| {
            Error::combine(
                Error::Provider(crash.clone()),
                Error::Provider(Host::CallCleanup {
                    cause: Arc::new(Host::CallObservation {
                        cause: Arc::new(cause),
                        observation: Arc::new(observation),
                    }),
                    cleanup: Arc::new(refused.clone()),
                }),
            )
        };
        for observation in [
            body.clone(),
            body.clone()
                .with_source(io::Error::from(io::ErrorKind::UnexpectedEof)),
        ] {
            assert!(lost(crash.clone(), observation.into()).provider_disconnected());
        }
        assert!(lost(body.clone().into(), body.clone().into()).provider_disconnected());
        for rejection in [
            ConnectError::permission_denied("denied"),
            ConnectError::unavailable("service refusal"),
            body,
        ] {
            assert!(!lost(rejection.into(), refused.clone()).provider_disconnected());
        }
        let protocol = Host::Protocol(Arc::new(ConnectError::data_loss("invalid frame")));
        assert!(!lost(crash.clone(), protocol).provider_disconnected());
        let sql = JobError::from(sea_orm::DbErr::Custom("storage failure".into()));
        let mixed = Error::combine(lost(crash.clone(), refused.clone()), sql.into());
        assert!(!mixed.provider_disconnected());
    }

    #[test]
    fn file_denial_requires_an_explicit_provider_marker() {
        use weft_plugin_sdk::{ConnectError, ErrorCode, target_permission_denied};
        let account = weft_plugin_host::Error::from(ConnectError::permission_denied("denied"));
        let target = weft_plugin_host::Error::from(target_permission_denied("denied"));
        assert_eq!(provider_file_failure(&account), None);
        assert_eq!(
            provider_file_failure(&target),
            Some((ErrorCode::PermissionDenied, FailureKind::Provider))
        );
        assert_eq!(
            Error::Provider(account).failure().kind,
            FailureKind::Authentication
        );
        assert_eq!(
            Error::Provider(target).failure().kind,
            FailureKind::Provider
        );
    }

    #[test]
    fn file_size_limit_failure_reports_exact_unsigned_sizes() {
        for (observed, limit, detail) in [
            (
                1025,
                1024,
                "reason=file_size_limit observed_bytes=1025 limit_bytes=1024",
            ),
            (
                u64::MAX,
                u64::MAX - 1,
                "reason=file_size_limit observed_bytes=18446744073709551615 limit_bytes=18446744073709551614",
            ),
        ] {
            let error = Error::Job(JobError::FileSizeLimit { observed, limit });
            assert!(!error.interrupted());
            assert_eq!(
                error.failure(),
                JobFailure {
                    kind: FailureKind::Capacity,
                    operation: "ingest".into(),
                    detail: detail.into(),
                }
            );
        }
    }

    #[test]
    fn file_size_limit_failure_keeps_primary_detail_through_cleanup() {
        let primary = Arc::new(JobError::FileSizeLimit {
            observed: u64::MAX,
            limit: 1024,
        });
        let error = Error::combine(
            Error::Job(JobError::Cleanup {
                primary: primary.clone(),
                cleanup: Arc::new(JobError::Schema),
            }),
            Error::Provider(weft_plugin_host::Error::Rpc(Arc::new(
                weft_plugin_sdk::ConnectError::unavailable("secret-context-must-not-persist"),
            ))),
        );
        assert_eq!(
            error.failure(),
            JobFailure {
                kind: FailureKind::Capacity,
                operation: "ingest".into(),
                detail: concat!(
                    "reason=file_size_limit observed_bytes=18446744073709551615 limit_bytes=1024",
                    "; cleanup: job schema or durable intent is inconsistent",
                    "; cleanup: provider Connect code: Unavailable",
                )
                .into(),
            }
        );
        let Error::Cleanup { cause, .. } = &error else {
            panic!("ingest cleanup must retain the primary branch");
        };
        let Error::Job(JobError::Cleanup {
            primary: retained, ..
        }) = cause.as_ref()
        else {
            panic!("job cleanup must retain the typed size limit");
        };
        assert!(Arc::ptr_eq(retained, &primary));
    }

    #[test]
    fn other_capacity_failures_keep_existing_details() {
        for (error, detail) in [
            (
                Error::Capacity,
                "ingest scheduling or staging budget exhausted",
            ),
            (
                Error::Job(JobError::Capacity),
                "persistent job or target budget exhausted",
            ),
        ] {
            assert_eq!(
                error.failure(),
                JobFailure {
                    kind: FailureKind::Capacity,
                    operation: "ingest".into(),
                    detail: detail.into(),
                }
            );
        }
    }
}
