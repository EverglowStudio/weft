//! Explicit native ingestion: provider bytes, bounded staging, verified CAS,
//! then an Item/fact/result transaction fenced by the durable job claim.
#![cfg(unix)]

mod disk;
mod error;
mod pipeline;
mod publish;
mod runtime;

pub use error::{Error, Result};
pub use runtime::{CompletionObserver, Config, IngestRuntime, RunHandle};
pub use weft_storage::jobs::{
    FailureKind, JobFailure, JobKey, JobSnapshot, JobState, JobStore, SubmitJob,
};

#[cfg(test)]
mod publication_contracts;
