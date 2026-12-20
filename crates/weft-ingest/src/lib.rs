#![recursion_limit = "256"]
//! Explicit native ingestion: provider bytes, bounded staging, verified CAS,
//! then an Item/fact/result transaction fenced by the durable job claim.
#![cfg(unix)]
#[cfg(test)]
#[path = "../tests/support/store.rs"]
mod fixture_store;

#[cfg(test)]
extern crate self as weft_ingest;

pub mod detached;
pub mod disk;
pub mod jobs;
pub use jobs::offline;
mod error;
mod pipeline;
mod progress;
mod runtime;
mod sha256;

pub use detached::{
    DetachedFileReader, DetachedProgressSink, DetachedReadRequest, DetachedReadResult,
};
pub use disk::{DetachedStageWriter, DetachedStagedFile};
pub use error::{Error, Result, provider_file_failure, target_failure_kind};
pub use jobs::{
    CompletedJobReceipt, CurrentClaimSnapshot, ExpectedClaimPrecondition, FailureKind,
    HandoffClaimExpectation, IncrementalDiscovery, JobBudget, JobDetailsState, JobFailure, JobKey,
    JobQuotaUsage, JobRecord, JobSnapshot, JobState, JobStore, MAX_OFFLINE_VERSION_PIN_BATCH,
    OfflineVersionPinEntry, OfflineVersionPinOutcome, OfflineVersionPinReport,
    OfflineVersionPinScope, SettledJobReceipt, SubmitJob,
};
pub use progress::{
    ActiveTargetProgress, ProgressOutcome, ProgressSnapshot, ProgressStream, StageSummary,
};
pub use runtime::{
    CompletionObserver, Config, ContextPreparation, DownloadAdmission, IngestRuntime, RunHandle,
};
pub use weft_plugin_sdk::{
    ProgressPhase, ProgressStageState, ProgressTotalKind, ProgressUnit, ProviderCapacity,
};

#[cfg(test)]
mod publication_contracts;
