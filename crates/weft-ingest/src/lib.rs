//! Explicit native ingestion: provider bytes, bounded staging, verified CAS,
//! then an Item/fact/result transaction fenced by the durable job claim.
#![cfg(unix)]

mod disk;
mod error;
mod pipeline;
mod progress;
mod runtime;

pub use error::{Error, Result};
pub use progress::{ProgressOutcome, ProgressSnapshot, ProgressStream};
pub use runtime::{CompletionObserver, Config, ContextPreparation, IngestRuntime, RunHandle};
pub use weft_plugin_sdk::ProgressTotalKind;
pub use weft_storage::jobs::{
    CompletedJobReceipt, FailureKind, JobFailure, JobKey, JobRecord, JobSnapshot, JobState,
    JobStore, SubmitJob,
};

#[cfg(test)]
mod publication_contracts;
