use crate::{CallbackTicket, Direction, Error, MAX_CALLBACK_ATTEMPTS, Result};
use std::sync::{Arc, Mutex};
use tokio::sync::watch;
use weft_mount_catalog::PublicationCallback;

struct Call {
    ticket: CallbackTicket,
    expected: PublicationCallback,
    active: usize,
    accepted: usize,
    sealed: bool,
    failure: Option<Error>,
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

    pub(crate) async fn drain(&self, ticket: &CallbackTicket) -> Result<()> {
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
                                Ok(())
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
    pub(crate) fn finish<T>(mut self, result: Result<T>) -> Result<T> {
        self.release(result.as_ref().map(|_| ()).map_err(Clone::clone));
        result
    }

    fn release(&mut self, result: Result<()>) {
        let mut state = self.gate.0.state.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(call) = state.call.as_mut()
            && call.ticket == self.ticket
        {
            call.active -= 1;
            if let Err(error) = result {
                call.failure.get_or_insert(error);
            }
        }
        self.finished = true;
        drop(state);
        self.gate
            .0
            .changed
            .send_modify(|revision| *revision = revision.wrapping_add(1));
    }
}

impl Drop for CallbackLease {
    fn drop(&mut self) {
        if !self.finished {
            self.release(Err(Error::ReplyLost));
        }
    }
}

#[cfg(test)]
#[path = "gate_tests.rs"]
mod tests;
