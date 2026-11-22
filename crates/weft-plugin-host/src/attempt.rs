use crate::{Error, ProgressSink, progress::ObserveValidator};
use std::sync::{Arc, Mutex};
use weft_plugin_sdk::{CancellationToken, Invocation, ProgressFrame, check_invocation};

struct Current {
    number: u64,
    cancelled: CancellationToken,
}

/// A live request authority. Reuse its lineage for retries; do not recreate an
/// older attempt from untrusted plugin data. `weft-ingest` must also check its durable
/// lease inside the transaction that publishes an ingest result.
#[derive(Clone)]
pub struct Attempt {
    request_id: Arc<str>,
    operation: Option<Arc<str>>,
    pub(crate) legacy_lane: Arc<tokio::sync::Mutex<()>>,
    number: u64,
    current: Arc<Mutex<Current>>,
    pub(crate) cancelled: CancellationToken,
    pub(crate) progress: ProgressSink,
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
            operation: None,
            legacy_lane: Default::default(),
            number,
            current: Arc::new(Mutex::new(Current {
                number,
                cancelled: cancelled.clone(),
            })),
            cancelled,
            progress: ProgressSink::channel().0,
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
            operation: self.operation.clone(),
            legacy_lane: self.legacy_lane.clone(),
            number,
            current: self.current.clone(),
            cancelled,
            progress: self.progress.clone(),
        })
    }
    /// Admit sibling target operations under the original job request and attempt.
    /// The provider still sees the request ID bound to its prepared context.
    pub fn child(&self, target_key: &str) -> Result<Self, Error> {
        if target_key.len() != 64 || !target_key.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(Error::Invalid("invalid operation ID"));
        }
        self.ensure_current()?;
        Ok(Self {
            operation: Some(Arc::from(target_key)),
            progress: ProgressSink::channel().0,
            ..self.clone()
        })
    }

    pub(crate) fn admission_options(
        &self,
        options: connectrpc::client::CallOptions,
    ) -> connectrpc::client::CallOptions {
        match &self.operation {
            Some(id) => options.with_header(weft_plugin_sdk::OPERATION_HEADER, id.as_ref()),
            None => options,
        }
    }

    /// Attach a bounded observer while retaining this exact current/cancel lineage.
    pub fn with_progress(&self, sink: ProgressSink) -> Self {
        Self {
            progress: sink,
            ..self.clone()
        }
    }

    pub(crate) fn publish_progress<T>(
        &self,
        publish: impl FnOnce(&ProgressSink) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let current = self.current.lock().expect("plugin attempt lock");
        if current.number != self.number {
            return Err(Error::StaleAttempt);
        }
        if self.cancelled.is_cancelled() {
            return Err(Error::Cancelled);
        }
        publish(&self.progress)
    }

    pub(crate) fn finish_progress(&self, invocation: &Invocation, error: Option<Error>) {
        let current = self.current.lock().expect("plugin attempt lock");
        if current.number != self.number {
            return;
        }
        // Keep this invocation's final availability/closure after cancellation,
        // without publishing counters. The sink also fences the exact lease.
        if let Some(error) = error {
            self.progress.unavailable(invocation, error);
        } else {
            self.progress.finish(invocation);
        }
    }

    pub(crate) fn observe_progress(
        &self,
        validator: &mut ObserveValidator,
        invocation: &Invocation,
        frame: &ProgressFrame,
    ) -> Result<(), Error> {
        validator.accept(invocation, frame)?;
        if let Some(value) = frame.progress.as_option() {
            match self.publish_progress(|sink| sink.accept(invocation, value, false)) {
                // Cancellation fences counters, never this lease's wire checks.
                Err(Error::Cancelled | Error::StaleAttempt) => {}
                result => result?,
            }
        }
        Ok(())
    }
    pub fn cancel(&self) {
        let _current = self.current.lock().expect("plugin attempt lock");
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
