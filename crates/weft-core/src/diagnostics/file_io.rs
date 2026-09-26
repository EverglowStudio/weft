//! Bounded, optional observations of owned file work, never durable authority.
//!
//! Scopes carry only internal numeric correlation and fixed categories. Hosts may
//! snapshot in-flight work without enabling logs. Spawn boundaries must explicitly
//! carry `Context`; tracing span inheritance is neither assumed nor required.

mod context;
mod io;
mod state;

pub use context::emit_snapshot;
pub use context::{Context, PhaseGuard, Task, current, phase, record};
pub use io::{Io, IoKind};
pub use state::{
    ActivePhase, COUNTER_COUNT, Counter, MAX_ACTIVE_PHASES, MAX_ACTIVE_TASKS, MAX_COMPLETED_TASKS,
    MAX_PHASE_EVENTS, Phase, PhaseSummary, Snapshot, TaskKind, TaskSnapshot, WaitReason, snapshot,
};

#[cfg(test)]
mod tests;
