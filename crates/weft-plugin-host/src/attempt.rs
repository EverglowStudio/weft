use crate::Error;
use std::sync::{Arc, Mutex};
use weft_plugin_sdk::{CancellationToken, Invocation, check_invocation};

struct Current {
    number: u64,
    cancelled: CancellationToken,
}

/// A live request authority. Reuse its lineage for retries; do not recreate an
/// older attempt from untrusted plugin data. P12 must also check its durable
/// lease inside the transaction that publishes an ingest result.
#[derive(Clone)]
pub struct Attempt {
    request_id: Arc<str>,
    number: u64,
    current: Arc<Mutex<Current>>,
    pub(crate) cancelled: CancellationToken,
}
impl Attempt {
    pub fn new(request_id: impl Into<String>, number: u64) -> Result<Self, Error> {
        let request_id = request_id.into();
        check_invocation(&Invocation {
            request_id: request_id.clone(),
            attempt: number,
            ..Default::default()
        })?;
        let cancelled = CancellationToken::new();
        Ok(Self {
            request_id: request_id.into(),
            number,
            current: Arc::new(Mutex::new(Current {
                number,
                cancelled: cancelled.clone(),
            })),
            cancelled,
        })
    }
    /// Atomically fences all old queued, in-flight and already-buffered results.
    pub fn supersede(&self, number: u64) -> Result<Self, Error> {
        let mut current = self.current.lock().expect("plugin attempt lock");
        if current.number != self.number {
            return Err(Error::StaleAttempt);
        }
        if number <= current.number {
            return Err(Error::Invalid("attempt must increase"));
        }
        current.cancelled.cancel();
        let cancelled = CancellationToken::new();
        *current = Current {
            number,
            cancelled: cancelled.clone(),
        };
        Ok(Self {
            request_id: self.request_id.clone(),
            number,
            current: self.current.clone(),
            cancelled,
        })
    }
    pub fn cancel(&self) {
        self.cancelled.cancel();
    }
    pub fn ensure_current(&self) -> Result<(), Error> {
        let current = self.current.lock().expect("plugin attempt lock");
        if current.number != self.number {
            Err(Error::StaleAttempt)
        } else if self.cancelled.is_cancelled() {
            Err(Error::Cancelled)
        } else {
            Ok(())
        }
    }
    pub fn invocation(&self) -> Invocation {
        Invocation {
            request_id: self.request_id.to_string(),
            attempt: self.number,
            ..Default::default()
        }
    }
    pub(crate) fn invalid_error(&self) -> Error {
        self.ensure_current().err().unwrap_or(Error::Cancelled)
    }
}
