use crate::{CallbackTicket, Direction, Error, MAX_CALLBACK_ATTEMPTS, Result};
use std::sync::{Arc, Mutex};
use tokio::sync::watch;
use weft_mount_catalog::{CallbackObsoleteReason, CatalogError, PublicationCallback};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Disposition {
    Applied,
    Rejected(CallbackObsoleteReason),
}

impl Disposition {
    pub(crate) fn applied(self) -> Result<()> {
        match self {
            Self::Applied => Ok(()),
            Self::Rejected(reason) => Err(rejected(reason)),
        }
    }
}

pub(crate) fn obsolete(error: &Error) -> Option<CallbackObsoleteReason> {
    match error {
        Error::Catalog(CatalogError::ObsoleteRejected { reason }) => Some(*reason),
        _ => None,
    }
}

pub(crate) fn rejected(reason: CallbackObsoleteReason) -> Error {
    CatalogError::ObsoleteRejected { reason }.into()
}

struct Call {
    ticket: CallbackTicket,
    expected: PublicationCallback,
    active: usize,
    accepted: usize,
    sealed: bool,
    failure: Option<Error>,
    disposition: Option<Disposition>,
}

struct State {
    session: Option<String>,
    step: u64,
    call: Option<Call>,
}

struct Inner {
    state: Mutex<State>,
    changed: watch::Sender<u64>,
}

/// One operation step at a time. It holds counters and exact expected operands,
/// never a database connection, transaction, filesystem descriptor, or I/O lock.
#[derive(Clone)]
pub(crate) struct Gate(Arc<Inner>);

impl Gate {
    pub(crate) fn new() -> Self {
        let (changed, _) = watch::channel(0);
        Self(Arc::new(Inner {
            state: Mutex::new(State {
                session: None,
                step: 0,
                call: None,
            }),
            changed,
        }))
    }

    pub(crate) fn session(&self, session: Option<String>) -> Result<()> {
        let mut state = self.0.state.lock().unwrap_or_else(|p| p.into_inner());
        if state.call.is_some() {
            return Err(Error::ReconciliationRequired);
        }
        state.session = session;
        state.step = 0;
        Ok(())
    }

    /// The syscall queue calls this only between fully drained steps. Keeping
    /// that queue occupied also prevents another step during namespace checks.
    pub(crate) fn quiescent(&self) -> Result<(String, u64)> {
        let state = self.0.state.lock().unwrap_or_else(|p| p.into_inner());
        if state.call.is_some() {
            return Err(Error::ReconciliationRequired);
        }
        Ok((state.session.clone().ok_or(Error::Unmounted)?, state.step))
    }

    pub(crate) fn arm(
        &self,
        operation: &str,
        expected: PublicationCallback,
    ) -> Result<CallbackTicket> {
        let mut state = self.0.state.lock().unwrap_or_else(|p| p.into_inner());
        let session_id = state.session.clone().ok_or(Error::Unmounted)?;
        if state.call.is_some() {
            return Err(Error::ReconciliationRequired);
        }
        state.step = state.step.checked_add(1).ok_or(Error::Capacity)?;
        let ticket = CallbackTicket {
            session_id,
            operation_id: operation.to_owned(),
            step: state.step,
            direction: match expected {
                PublicationCallback::RevertRename { .. }
                | PublicationCallback::RevertRemove { .. } => Direction::Revert,
                _ => Direction::Forward,
            },
        };
        state.call = Some(Call {
            ticket: ticket.clone(),
            expected,
            active: 0,
            accepted: 0,
            sealed: false,
            failure: None,
            disposition: None,
        });
        Ok(ticket)
    }

    pub(crate) fn ticket(&self, session: &str, operation: &str) -> Result<CallbackTicket> {
        let state = self.0.state.lock().unwrap_or_else(|p| p.into_inner());
        let call = state.call.as_ref().ok_or(Error::CallbackMismatch)?;
        if call.sealed || call.ticket.session_id != session || call.ticket.operation_id != operation
        {
            return Err(Error::CallbackMismatch);
        }
        Ok(call.ticket.clone())
    }

    pub(crate) fn admit(
        &self,
        ticket: &CallbackTicket,
        callback: &PublicationCallback,
    ) -> Result<CallbackLease> {
        let mut state = self.0.state.lock().unwrap_or_else(|p| p.into_inner());
        let call = state.call.as_mut().ok_or(Error::CallbackMismatch)?;
        if call.sealed || call.ticket != *ticket || call.expected != *callback {
            return Err(Error::CallbackMismatch);
        }
        if call.accepted == MAX_CALLBACK_ATTEMPTS {
            return Err(Error::Capacity);
        }
        call.active += 1;
        call.accepted += 1;
        Ok(CallbackLease {
            gate: self.clone(),
            ticket: ticket.clone(),
            finished: false,
        })
    }

    /// Call only after joining the real blocking syscall. Seal rejects new SQL;
    /// already admitted callbacks continue in the owned callback queue.
    pub(crate) fn seal(&self, ticket: &CallbackTicket) -> Result<()> {
        let mut state = self.0.state.lock().unwrap_or_else(|p| p.into_inner());
        let call = state.call.as_mut().ok_or(Error::CallbackMismatch)?;
        if call.ticket != *ticket {
            return Err(Error::CallbackMismatch);
        }
        call.sealed = true;
        Ok(())
    }

    pub(crate) async fn drain(&self, ticket: &CallbackTicket) -> Result<Disposition> {
        let mut changed = self.0.changed.subscribe();
        loop {
            {
                let mut state = self.0.state.lock().unwrap_or_else(|p| p.into_inner());
                let call = state.call.as_ref().ok_or(Error::CallbackMismatch)?;
                if call.ticket != *ticket || !call.sealed {
                    return Err(Error::CallbackMismatch);
                }
                if call.active == 0 {
                    let call = state.call.take().expect("checked active call");
                    return call.failure.map_or_else(
                        || {
                            if call.accepted == 0 {
                                Err(Error::ReplyLost)
                            } else {
                                call.disposition.ok_or(Error::ReplyLost)
                            }
                        },
                        Err,
                    );
                }
            }
            changed.changed().await.map_err(|_| Error::ReplyLost)?;
        }
    }
}

pub(crate) struct CallbackLease {
    gate: Gate,
    ticket: CallbackTicket,
    finished: bool,
}

impl CallbackLease {
    /// The serial callback lane consults this before SQL. Once rejected, every
    /// already accepted attempt replays that exact verdict even after an ABA.
    pub(crate) fn rejection(&self) -> Result<Option<CallbackObsoleteReason>> {
        let state = self.gate.0.state.lock().unwrap_or_else(|p| p.into_inner());
        let call = state
            .call
            .as_ref()
            .filter(|c| c.ticket == self.ticket)
            .ok_or(Error::CallbackMismatch)?;
        if let Some(error) = &call.failure {
            return Err(error.clone());
        }
        Ok(match call.disposition {
            Some(Disposition::Rejected(reason)) => Some(reason),
            _ => None,
        })
    }

    /// Record SQL before publishing its DTO. No later reply can turn an applied
    /// attempt, a different rejection, or a true failure into all-rejected.
    pub(crate) fn record<T>(&self, result: Result<T>) -> Result<T> {
        let mut state = self.gate.0.state.lock().unwrap_or_else(|p| p.into_inner());
        let call = state
            .call
            .as_mut()
            .filter(|c| c.ticket == self.ticket)
            .ok_or(Error::CallbackMismatch)?;
        let disposition = match &result {
            Ok(_) => Some(Disposition::Applied),
            Err(error) => match obsolete(error) {
                Some(reason) => Some(Disposition::Rejected(reason)),
                None => {
                    call.failure.get_or_insert(error.clone());
                    None
                }
            },
        };
        if let Some(next) = disposition {
            if call.disposition.is_some_and(|old| old != next) {
                call.failure.get_or_insert(Error::CallbackMismatch);
            } else {
                call.disposition = Some(next);
            }
        }
        match &call.failure {
            // Reply completion can add Cleanup to the original SQL error.
            // Preserve that complete causal result while retaining the first
            // failure in the step. A naked logical marker never masks it.
            Some(_)
                if result
                    .as_ref()
                    .is_err_and(|error| obsolete(error).is_none()) =>
            {
                result
            }
            Some(error) => Err(error.clone()),
            None => result,
        }
    }

    /// Only called after the actual negative reply and its owned cleanup return
    /// Ok. The observer retains the original typed error; the lane retains no
    /// new failure. A previous failure must reach the Task as well as drain.
    pub(crate) fn finish_rejected(mut self, reason: CallbackObsoleteReason) -> Result<()> {
        let checked = match self.rejection() {
            Ok(Some(saved)) if saved == reason => Ok(()),
            Ok(_) => Err(Error::CallbackMismatch),
            Err(error) => Err(error),
        };
        self.release(checked)
    }

    pub(crate) fn finish<T>(mut self, result: Result<T>) -> Result<T> {
        let result = self.record(result);
        let released = self.release(result.as_ref().map(|_| ()).map_err(Clone::clone));
        match result {
            Ok(value) => released.map(|()| value),
            Err(error) => Err(error),
        }
    }

    fn release(&mut self, result: Result<()>) -> Result<()> {
        let mut state = self.gate.0.state.lock().unwrap_or_else(|p| p.into_inner());
        let outcome = if let Some(call) = state.call.as_mut()
            && call.ticket == self.ticket
        {
            call.active -= 1;
            if let Err(error) = result {
                call.failure.get_or_insert(error);
            }
            call.failure.clone().map_or(Ok(()), Err)
        } else {
            Err(Error::CallbackMismatch)
        };
        self.finished = true;
        drop(state);
        self.gate
            .0
            .changed
            .send_modify(|revision| *revision = revision.wrapping_add(1));
        outcome
    }
}

impl Drop for CallbackLease {
    fn drop(&mut self) {
        if !self.finished {
            let _ = self.release(Err(Error::ReplyLost));
        }
    }
}

#[cfg(test)]
#[path = "gate_tests.rs"]
mod tests;
