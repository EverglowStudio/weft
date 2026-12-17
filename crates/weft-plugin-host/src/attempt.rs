use crate::{Error, ProgressSink, progress::ObserveValidator};
use std::sync::{Arc, Mutex, OnceLock};
use weft_plugin_sdk::{
    CancellationToken, ConnectError, Invocation, ProgressFrame, check_invocation,
};

/// Host-owned policy for Describe, Discover and Read. Hooks run synchronously
/// outside host locks and must not block.
pub trait DataCallPolicy: Send + Sync {
    /// Read-only check before queueing and again immediately before the data RPC.
    fn admit(&self) -> Result<(), ConnectError>;

    /// Called once after the final admission check, immediately before dispatch.
    /// Queued attempts and failed session opens never consume a data call.
    fn dispatched(&self) {}

    /// Record a direct RPC failure before observation and cleanup are folded in.
    fn failed(&self, error: &ConnectError);
}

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
    account_ref: Arc<OnceLock<Option<String>>>,
    data_policy: Arc<OnceLock<Arc<dyn DataCallPolicy>>>,
    operation: Option<Arc<str>>,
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
            account_ref: Arc::new(OnceLock::new()),
            data_policy: Arc::new(OnceLock::new()),
            operation: None,
            number,
            current: Arc::new(Mutex::new(Current {
                number,
                cancelled: cancelled.clone(),
            })),
            cancelled,
            progress: ProgressSink::channel().0,
        })
    }
    /// Bind the public account UUID before first reading the invocation or calling the plugin.
    /// Context preparation and its target operations share this binding. Rebinding it fails.
    pub fn bind_account_ref(&self, account_ref: Option<&str>) -> Result<(), Error> {
        let invocation = self.make_invocation(account_ref.map(str::to_owned));
        check_invocation(&invocation)?;
        let current = self.current.lock().expect("plugin attempt lock");
        if current.number != self.number {
            return Err(Error::StaleAttempt);
        }
        if self.cancelled.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let bound = self.account_ref.get_or_init(|| invocation.account_ref);
        if bound.as_deref() != account_ref {
            return Err(Error::Invalid("attempt account reference is already bound"));
        }
        Ok(())
    }

    /// Bind once across all clones and child targets. Superseding attempts
    /// inherit the policy, including its shared state.
    pub fn bind_data_policy(&self, policy: Arc<dyn DataCallPolicy>) -> Result<(), Error> {
        let current = self.current.lock().expect("plugin attempt lock");
        if current.number != self.number {
            return Err(Error::StaleAttempt);
        }
        if self.cancelled.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let result = self.data_policy.set(policy);
        drop(current);
        result.map_err(|_| Error::Invalid("attempt data policy is already bound"))
    }

    pub(crate) fn admit_data(&self) -> Result<Option<&dyn DataCallPolicy>, Error> {
        let policy = self.data_policy.get().map(Arc::as_ref);
        if let Some(policy) = policy {
            self.ensure_current()?;
            policy.admit().map_err(policy_refusal)?;
        }
        Ok(policy)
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
        // Snapshot before waking retired work. Its first invocation read can
        // still bind its own generation to anonymous during cancellation.
        let account_ref = Arc::new((*self.account_ref).clone());
        let data_policy = Arc::new((*self.data_policy).clone());
        current.cancelled.cancel();
        let cancelled = CancellationToken::new();
        current.number = number;
        current.cancelled = cancelled.clone();
        Ok(Self {
            request_id: self.request_id.clone(),
            account_ref,
            data_policy,
            operation: self.operation.clone(),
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
        self.make_invocation(self.account_ref.get_or_init(|| None).clone())
    }
    fn make_invocation(&self, account_ref: Option<String>) -> Invocation {
        Invocation {
            request_id: self.request_id.to_string(),
            attempt: self.number,
            account_ref,
            ..Default::default()
        }
    }
    pub(crate) fn invalid_error(&self) -> Error {
        self.ensure_current().err().unwrap_or(Error::Cancelled)
    }
}

// A local policy refusal is request-scoped. Unmarked wire errors with these
// codes would otherwise quarantine the process during the worker's cleanup.
fn policy_refusal(mut error: ConnectError) -> Error {
    use weft_plugin_sdk::{
        ErrorCode, ErrorDetail, REQUEST_CAPACITY_DETAIL, REQUEST_DATA_LOSS_DETAIL, RequestCapacity,
        RequestDataLoss,
    };
    let detail = match error.code {
        ErrorCode::ResourceExhausted => {
            ErrorDetail::from_message(REQUEST_CAPACITY_DETAIL, &RequestCapacity::default())
        }
        ErrorCode::DataLoss => {
            ErrorDetail::from_message(REQUEST_DATA_LOSS_DETAIL, &RequestDataLoss::default())
        }
        _ => return error.into(),
    };
    if !error
        .details
        .iter()
        .any(|existing| existing.type_url == detail.type_url)
    {
        error.details.push(detail);
    }
    error.into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn account_binding_is_shared_by_the_attempt_lineage() {
        let account = Some("ba680d2a-4141-4aec-baac-000000000001");
        let attempt = Attempt::new("scoped", 1).unwrap();
        let child = attempt.child(&"a".repeat(64)).unwrap();
        assert!(attempt.bind_account_ref(Some("invalid")).is_err());
        attempt.bind_account_ref(account).unwrap();
        child.bind_account_ref(account).unwrap();
        assert_eq!(child.invocation().account_ref.as_deref(), account);
        assert!(child.bind_account_ref(None).is_err());
        assert_eq!(
            attempt
                .supersede(2)
                .unwrap()
                .invocation()
                .account_ref
                .as_deref(),
            account
        );

        let anonymous = Attempt::new("anonymous", 1).unwrap();
        assert!(anonymous.invocation().account_ref.is_none());
        assert!(anonymous.bind_account_ref(account).is_err());
        anonymous.bind_account_ref(None).unwrap();
    }
}
