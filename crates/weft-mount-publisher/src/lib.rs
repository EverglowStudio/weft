//! Native publication of durable graph changes through mounted filesystem calls.
#![cfg(any(target_os = "macos", target_os = "linux"))]

mod error;
mod executor;
mod gate;
mod native;
mod planner;
mod publication;
mod queue;
mod repository;
mod runtime;
mod task;
mod types;
mod verification;
mod worker;

pub use error::{Error, Result};
pub use runtime::Publisher;
pub use task::Task;
pub use types::{
    CallbackTicket, Direction, InspectSnapshot, InspectWriteRevision, Inspector, MountedSession,
    Progress,
};

/// Whether publication crossed the native callback or found the real name
/// already removed by the time it inspected the attached directory.
pub enum LiveChangeOutcome {
    Applied,
    AlreadyAbsent,
}

/// Each owned queue admits at most this many waiting operations, plus one active.
pub const QUEUE_CAPACITY: usize = 16;

/// Maximum admitted callback attempts for one exact syscall step.
pub const MAX_CALLBACK_ATTEMPTS: usize = 16;

#[cfg(test)]
mod contracts;

#[cfg(test)]
mod content_tests;
