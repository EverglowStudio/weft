use crate::{
    Attempt, Error, PluginHandle,
    process::{CONTROL_TIMEOUT, Runtime},
    progress::ObserveValidator,
    protocol,
    slots::SlotPermit,
};
use connectrpc::client::CallOptions;
use std::{future::Future, sync::Arc, time::Duration};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot},
    time::Instant,
};
use weft_plugin_sdk::*;

#[allow(dead_code)]
enum Permits {
    Listing(OwnedSemaphorePermit, OwnedSemaphorePermit),
    File(SlotPermit),
}

struct CancelOnDrop(CancellationToken);
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

struct Admission {
    timeout: Duration,
    deadline: Instant,
    queued: Option<OwnedSemaphorePermit>,
}

impl Admission {
    fn new(timeout: Duration) -> Result<Self, Error> {
        if timeout.is_zero() {
            return Err(Error::Invalid("call timeout must be nonzero"));
        }
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or(Error::Invalid("call timeout overflow"))?;
        Ok(Self {
            timeout,
            deadline,
            queued: None,
        })
    }
}

impl Runtime {
    fn queue(&self, listing: bool) -> &Arc<Semaphore> {
        if listing {
            &self.scheduler.listing_queue
        } else {
            &self.scheduler.queue
        }
    }

    async fn wait_for_admission(
        &self,
        attempt: &Attempt,
        listing: bool,
        timeout: Duration,
    ) -> Result<Admission, Error> {
        let mut admission = Admission::new(timeout)?;
        // The already admitted job owns this future until a queue permit is available.
        // Dropping it removes the waiter before any host worker is spawned.
        let queued = tokio::select! {
            biased;
            _ = attempt.cancelled.cancelled() => return Err(attempt.invalid_error()),
            _ = self.stop.cancelled() => return Err(self.stopped_error()),
            permit = tokio::time::timeout_at(admission.deadline, self.queue(listing).clone().acquire_owned()) => {
                permit.map_err(|_| Error::Timeout)?.map_err(|_| Error::Closed)?
            }
        };
        admission.queued = Some(queued);
        Ok(admission)
    }

    fn launch<T, F, Fut>(
        self: &Arc<Self>,
        attempt: Attempt,
        admission: Admission,
        cancelled: CancellationToken,
        listing: bool,
        continuation: bool,
        operation: F,
    ) -> Result<oneshot::Receiver<Result<T, Error>>, Error>
    where
        T: Send + 'static,
        F: FnOnce(Arc<UnixClient>, Invocation, CallOptions) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T, Error>> + Send + 'static,
    {
        attempt.ensure_current()?;
        let gate = self.gate.lock().expect("plugin admission lock");
        if *gate || self.stop.is_cancelled() {
            return Err(self.stopped_error());
        }
        let queued = match admission.queued {
            Some(permit) => permit,
            None => self
                .queue(listing)
                .clone()
                .try_acquire_owned()
                .map_err(|_| Error::Capacity)?,
        };
        let (send, receive) = oneshot::channel();
        let runtime = self.clone();
        let deadline = admission.deadline;
        self.tracker.spawn(async move {
            let result = runtime
                .run(
                    attempt,
                    deadline,
                    cancelled,
                    queued,
                    listing,
                    continuation,
                    operation,
                )
                .await;
            let _ = send.send(result);
        });
        drop(gate);
        Ok(receive)
    }

    #[allow(clippy::too_many_arguments)]
    async fn run<T, F, Fut>(
        &self,
        attempt: Attempt,
        deadline: Instant,
        cancelled: CancellationToken,
        queued: OwnedSemaphorePermit,
        listing: bool,
        continuation: bool,
        operation: F,
    ) -> Result<T, Error>
    where
        F: FnOnce(Arc<UnixClient>, Invocation, CallOptions) -> Fut,
        Fut: Future<Output = Result<T, Error>>,
    {
        // Acquire a plugin slot first so one saturated plugin cannot occupy all
        // global slots while waiting. Waiting admissions retain a queue permit.
        let permits = self
            .select(&attempt, &cancelled, Some(deadline), async {
                if listing {
                    let local = self
                        .listings
                        .clone()
                        .acquire_owned()
                        .await
                        .map_err(|_| Error::Closed)?;
                    let global = self
                        .scheduler
                        .listings
                        .clone()
                        .acquire_owned()
                        .await
                        .map_err(|_| Error::Closed)?;
                    Ok(Permits::Listing(local, global))
                } else {
                    let permit = self
                        .scheduler
                        .file_slots
                        .acquire(self.plugin_key, continuation)
                        .await;
                    Ok(Permits::File(permit))
                }
            })
            .await?;
        drop(queued);
        let client = self.client()?;
        let mut invocation = attempt.invocation();
        invocation.discovery_listing = listing;
        invocation.instance_id = self
            .manifest
            .get()
            .expect("registered manifest")
            .instance_id
            .clone();
        let mut opened = false;
        let mut observer = None;
        let mut observation = ObserveValidator::default();
        let mut observation_failure = None;
        let mut bound = false;
        let run_deadline = (!listing).then_some(deadline);
        let stream_options = || run_deadline.map_or_else(CallOptions::default, options);
        let mut result = self
            .select(&attempt, &cancelled, run_deadline, async {
                attempt.ensure_current()?;
                opened = true;
                let admitted = match client
                    .open_with_options(invocation.clone(), attempt.admission_options(options(deadline)))
                    .await
                {
                    Ok(response) => response.into_owned(),
                    Err(error) => {
                        // A definitive admission refusal created no lease. In
                        // particular, do not revoke a different active call
                        // after a duplicate request/attempt was rejected.
                        if matches!(
                            error.code,
                            ErrorCode::Aborted
                                | ErrorCode::AlreadyExists
                                | ErrorCode::InvalidArgument
                                | ErrorCode::FailedPrecondition
                                | ErrorCode::ResourceExhausted
                                | ErrorCode::Unimplemented
                        ) {
                            opened = false;
                        }
                        return Err(error.into());
                    }
                };
                if admitted.lease_id == 0
                    || admitted.request_id != invocation.request_id
                    || admitted.attempt != invocation.attempt
                    || admitted.instance_id != invocation.instance_id
                    || admitted.account_ref != invocation.account_ref
                {
                    return Err(protocol(ConnectError::aborted(
                        "invalid plugin invocation lease",
                    )));
                }
                invocation = admitted;
                attempt.publish_progress(|sink| {
                    sink.pending(&invocation);
                    Ok(())
                })?;
                let mut stream = tokio::time::timeout_at(deadline, client
                    .observe_progress_with_options(
                        invocation.clone(),
                        stream_options()
                            .with_max_message_size(MAX_PROGRESS_BYTES)
                            .with_element_memory_limit(MAX_PROGRESS_BYTES * 2),
                    )).await.map_err(|_| Error::Timeout)?
                    .map_err(observation_error)?;
                let binding = tokio::time::timeout_at(deadline, stream.message())
                    .await.map_err(|_| Error::Timeout)?
                    .map_err(observation_error)?
                    .ok_or_else(|| protocol(ConnectError::data_loss("progress binding missing")))?
                    .to_owned_message();
                check_progress_frame(&binding, &invocation).map_err(protocol)?;
                if binding.sequence != 0 || binding.progress.is_set() || binding.finished {
                    return Err(protocol(ConnectError::data_loss(
                        "progress binding must precede operation",
                    )));
                }
                if let Some(stats) = binding.cache_stats.as_option() {
                    self.observe_cache_stats(&invocation.instance_id, stats);
                }
                attempt.publish_progress(|sink| {
                    sink.bind(&invocation);
                    Ok(())
                })?;
                observer = Some(stream);
                bound = true;
                let operation = operation(client.clone(), invocation.clone(), stream_options());
                tokio::pin!(operation);
                loop {
                    tokio::select! {
                        // Always poll the original operation even during a malicious
                        // observation flood. Its original deadline remains in force.
                        biased;
                        result = &mut operation => break result,
                        frame = async { observer.as_mut().expect("active progress reader").message().await }, if observer.is_some() => {
                            match frame {
                                Ok(Some(frame)) => {
                                    let frame = frame.to_owned_message();
                                    if let Err(error) = attempt.observe_progress(&mut observation, &invocation, &frame) {
                                        attempt.finish_progress(&invocation, Some(error.clone()));
                                        return Err(error);
                                    }
                                    if let Some(stats) = frame.cache_stats.as_option() {
                                        self.observe_cache_stats(&invocation.instance_id, stats);
                                    }
                                }
                                Ok(None) if observation.finished() => { observer = None; },
                                result => {
                                    let error = match result {
                                        Err(error) => observation_error(error),
                                        _ => Error::from(ConnectError::unavailable("progress observation ended before call drain")),
                                    };
                                    attempt.finish_progress(&invocation, Some(error.clone()));
                                    if error.is_protocol() { return Err(error); }
                                    observation_failure = Some(error);
                                    observer = None;
                                }
                            }
                        }
                    }
                }
            })
            .await;
        if !bound && invocation.lease_id != 0 {
            attempt.finish_progress(
                &invocation,
                Some(
                    result
                        .as_ref()
                        .err()
                        .cloned()
                        .unwrap_or(Error::WorkerStopped),
                ),
            );
        }
        // A cancelled Open may already have executed remotely: lease zero
        // cancels exactly this request/attempt in the current process instance.
        let control_deadline = Instant::now() + CONTROL_TIMEOUT;
        let cleanup = async {
            if !opened {
                return None;
            }
            match tokio::time::timeout_at(
                control_deadline,
                client.cancel_with_options(
                    invocation.clone(),
                    // The outer deadline owns this local timeout. An explicit
                    // deadline response from the plugin retains its remote origin.
                    attempt.admission_options(CallOptions::default()),
                ),
            )
            .await
            {
                Ok(Ok(_)) => None,
                Ok(Err(error)) => Some(Error::from(error)),
                Err(_) => Some(Error::Timeout),
            }
        };
        tokio::pin!(cleanup);
        let mut cleanup_pending = true;
        let mut cleanup_failure = None;
        let mut drain_deadline = run_deadline.unwrap_or(control_deadline);
        // Poll the original Cancel first, then drain Observe in this same worker.
        // Waiting for Observe before starting Cancel would deadlock on Active.finished.
        // A failed Cancel shares its existing control window with the tail; it
        // never leaves tracker/permits waiting for the longer business deadline.
        while cleanup_pending || observer.is_some() {
            tokio::select! {
                biased;
                failure = &mut cleanup, if cleanup_pending => {
                    cleanup_pending = false;
                    cleanup_failure = failure;
                    if cleanup_failure.is_some() {
                        drain_deadline = drain_deadline.min(control_deadline);
                    }
                }
                frame = async {
                    // Check before polling too: an always-ready invalid peer
                    // cannot extend the deadline by keeping message() ready.
                    if Instant::now() >= drain_deadline {
                        return Err(Error::Timeout);
                    }
                    tokio::time::timeout_at(
                        drain_deadline,
                        observer.as_mut().expect("active progress reader").message(),
                    ).await.map_err(|_| Error::Timeout)?
                        .map(|frame| frame.map(|frame| frame.to_owned_message()))
                        .map_err(observation_error)
                }, if observer.is_some() => {
                    let failure = match frame {
                        Ok(Some(frame)) => match attempt.observe_progress(&mut observation, &invocation, &frame) {
                            Ok(()) => {
                                if let Some(stats) = frame.cache_stats.as_option() {
                                    self.observe_cache_stats(&invocation.instance_id, stats);
                                }
                                continue;
                            }
                            Err(error) => Some(error),
                        },
                        Ok(None) if observation.finished() => None,
                        Ok(None) => Some(Error::from(ConnectError::unavailable("progress terminal missing"))),
                        Err(error) => Some(error),
                    };
                    if let Some(error) = &failure {
                        attempt.finish_progress(&invocation, Some(error.clone()));
                    }
                    observation_failure = failure;
                    observer = None;
                }
            }
        }
        // Observation loss alone remains advisory. If cleanup also failed,
        // keep that loss beside the business and cleanup causes as well.
        if let Some(error) = observation_failure
            && (error.is_protocol() || cleanup_failure.is_some())
        {
            result = match result {
                Ok(_) => Err(error),
                Err(cause) => Err(Error::CallObservation {
                    cause: Arc::new(cause),
                    observation: Arc::new(error),
                }),
            };
        }
        attempt.finish_progress(&invocation, None);
        // Retain the complete disposition once. Saving cleanup first would
        // make the sticky service failure lose the original call error.
        let result = match (result, cleanup_failure) {
            (Ok(value), None) => Ok(value),
            (Err(cause), None) => Err(cause),
            (Ok(_), Some(cleanup)) => Err(Error::Cleanup(Arc::new(cleanup))),
            (Err(cause), Some(cleanup)) => Err(Error::CallCleanup {
                cause: Arc::new(cause),
                cleanup: Arc::new(cleanup),
            }),
        };
        if let Err(error) = &result
            && error.requires_quarantine()
        {
            self.fail(error.clone());
        }
        drop(permits);
        match result {
            Ok(value) => {
                attempt.ensure_current()?;
                if self.stop.is_cancelled() {
                    Err(self.stopped_error())
                } else {
                    Ok(value)
                }
            }
            Err(error) => Err(error),
        }
    }

    async fn finish_call<T>(&self, result: Result<T, Error>) -> Result<T, Error> {
        if result.as_ref().is_err_and(Error::has_cleanup) {
            // Outside TaskTracker: wait for shutdown/kill, waitpid and socket
            // cleanup, retaining both the call and cleanup causes, if present.
            let _ = self.wait().await;
        }
        result
    }

    fn validate_delivery(
        &self,
        attempt: &Attempt,
        invocation: Option<&Invocation>,
    ) -> Result<(), Error> {
        attempt.ensure_current()?;
        let closing = self.gate.lock().expect("plugin admission lock");
        if *closing || self.stop.is_cancelled() {
            return Err(self.stopped_error());
        }
        if invocation.is_none_or(|invocation| {
            invocation.instance_id
                != self
                    .manifest
                    .get()
                    .expect("registered manifest")
                    .instance_id
        }) {
            return Err(protocol(ConnectError::aborted(
                "plugin process instance changed before delivery",
            )));
        }
        Ok(())
    }

    async fn select<T>(
        &self,
        attempt: &Attempt,
        cancelled: &CancellationToken,
        deadline: Option<Instant>,
        future: impl Future<Output = Result<T, Error>>,
    ) -> Result<T, Error> {
        tokio::select! {
            biased;
            _ = attempt.cancelled.cancelled() => Err(attempt.invalid_error()),
            _ = self.stop.cancelled() => Err(self.stopped_error()),
            _ = cancelled.cancelled() => Err(Error::Cancelled),
            _ = async {
                match deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending().await,
                }
            } => Err(Error::Timeout),
            result = future => result,
        }
    }
}
fn observation_error(error: ConnectError) -> Error {
    if matches!(
        error.code,
        ErrorCode::DataLoss | ErrorCode::ResourceExhausted | ErrorCode::InvalidArgument
    ) {
        protocol(error)
    } else {
        Error::from(error)
    }
}

fn options(deadline: Instant) -> CallOptions {
    // Connect serializes timeout headers in whole milliseconds. Round the wire
    // budget up so it cannot preempt the original host timer by truncation.
    let remaining = deadline.saturating_duration_since(Instant::now());
    let millis = remaining
        .as_nanos()
        .div_ceil(1_000_000)
        .min(u64::MAX as u128) as u64;
    CallOptions::default().with_timeout(Duration::from_millis(millis))
}

impl PluginHandle {
    /// Describe one target and wait for the stream's terminal frame, EOF and lease cleanup.
    pub async fn describe(
        &self,
        attempt: &Attempt,
        mut request: DiscoverRequest,
        timeout: Duration,
    ) -> Result<Target, Error> {
        request.describe_only = true;
        request.page_size = 1;
        let stream = self.discover_stream(attempt, request, timeout)?;
        Self::description(stream).await
    }

    /// Describe for an already bounded producer, waiting for a file queue slot.
    pub async fn describe_when_ready(
        &self,
        attempt: &Attempt,
        mut request: DiscoverRequest,
        timeout: Duration,
    ) -> Result<Target, Error> {
        request.describe_only = true;
        request.page_size = 1;
        let stream = self
            .discover_stream_when_ready(attempt, request, timeout)
            .await?;
        Self::description(stream).await
    }

    async fn description(mut stream: DiscoveryStream) -> Result<Target, Error> {
        let result = async {
            let entry = stream
                .message()
                .await?
                .and_then(|frame| frame.entry.into_option())
                .ok_or_else(|| protocol(ConnectError::data_loss("missing discovery entry")))?;
            if stream.message().await?.is_some() {
                return Err(protocol(ConnectError::data_loss(
                    "multiple describe-only batches",
                )));
            }
            Ok(entry)
        }
        .await;
        match result {
            Ok(entry) => Ok(entry),
            Err(cause) => match stream.cancel_and_wait().await {
                Ok(()) | Err(Error::Cancelled) => Err(cause),
                Err(drained) => Err(drained),
            },
        }
    }

    /// Execute one explicit action, using one Open and one Action RPC. No retry
    /// or replay is automatic. An error does not establish that external work
    /// was never sent; the caller owns its durable fence and reconciliation.
    pub async fn action(
        &self,
        attempt: &Attempt,
        mut request: ActionRequest,
        timeout: Duration,
    ) -> Result<ActionResponse, Error> {
        request.invocation = Some(attempt.invocation()).into();
        check_action_request(&request)?;
        if !self
            .manifest()
            .capabilities
            .iter()
            .any(|value| value == "action")
        {
            return Err(ConnectError::unimplemented("plugin action unavailable").into());
        }
        let guard = CancelOnDrop(CancellationToken::new());
        let result = self
            .runtime
            .launch(
                attempt.clone(),
                Admission::new(timeout)?,
                guard.0.clone(),
                false,
                false,
                move |client, invocation, options| async move {
                    request.invocation = Some(invocation.clone()).into();
                    check_action_request(&request)?;
                    let response = client
                        .action_with_options(request, options)
                        .await?
                        .into_owned();
                    check_action_response(&response).map_err(protocol)?;
                    check_echo(response.invocation.as_option(), &invocation).map_err(protocol)?;
                    Ok(response)
                },
            )?
            .await
            .map_err(|_| Error::WorkerStopped)?;
        self.runtime
            .finish_call(result.and_then(|response| {
                self.runtime
                    .validate_delivery(attempt, response.invocation.as_option())?;
                Ok(response)
            }))
            .await
    }

    /// Stream committed discovery batches under one lease. Long listings use
    /// separate bounded admission so a full file queue can still drain.
    pub fn discover_stream(
        &self,
        attempt: &Attempt,
        request: DiscoverRequest,
        timeout: Duration,
    ) -> Result<DiscoveryStream, Error> {
        self.discover_stream_admitted(attempt, request, Admission::new(timeout)?)
    }

    /// Wait for room in the host queue within the original call deadline.
    /// Intended for producers with an existing bound on their concurrent work.
    pub async fn discover_stream_when_ready(
        &self,
        attempt: &Attempt,
        request: DiscoverRequest,
        timeout: Duration,
    ) -> Result<DiscoveryStream, Error> {
        let admission = self
            .runtime
            .wait_for_admission(attempt, !request.describe_only, timeout)
            .await?;
        self.discover_stream_admitted(attempt, request, admission)
    }

    fn discover_stream_admitted(
        &self,
        attempt: &Attempt,
        mut request: DiscoverRequest,
        admission: Admission,
    ) -> Result<DiscoveryStream, Error> {
        let deadline = admission.deadline;
        let timeout = admission.timeout;
        request.invocation = Some(attempt.invocation()).into();
        DiscoveryValidator::new(&request)?;
        check_discovery_support(self.manifest(), &request)?;
        let cancelled = CancellationToken::new();
        let (send, receive) = mpsc::channel(1);
        let (lease_tx, lease) = tokio::sync::watch::channel(None);
        let listing = !request.describe_only;
        let completion = self.runtime.launch(
            attempt.clone(),
            admission,
            cancelled.clone(),
            listing,
            false,
            move |client, invocation, options| async move {
                request.invocation = Some(invocation.clone()).into();
                let mut validator = DiscoveryValidator::new(&request)?;
                lease_tx.send_replace(Some(invocation));
                let mut stream = client
                    .discover_stream_with_options(request, options)
                    .await?;
                loop {
                    let permit = send.reserve().await.map_err(|_| Error::Cancelled)?;
                    match stream.message().await? {
                        Some(frame) => {
                            let frame = frame.to_owned_message();
                            validator.accept(&frame).map_err(protocol)?;
                            permit.send(frame);
                        }
                        None => {
                            validator.finish().map_err(protocol)?;
                            return Ok(());
                        }
                    }
                }
            },
        )?;
        Ok(FrameStream {
            sequence: |frame: &DiscoveryFrame| frame.sequence,
            idle_timeout: listing.then_some(timeout),
            runtime: self.runtime.clone(),
            attempt: attempt.clone(),
            cancelled,
            receive,
            completion: Some(completion),
            job_result: None,
            terminal: None,
            previous: None,
            lease,
            deadline,
        })
    }

    /// Enqueue a bounded stream. The timeout starts now, including queue delay,
    /// provider execution and consumer backpressure. Poll until clean EOF;
    /// neither a data frame nor `complete` alone is a successful RPC result.
    pub fn read(
        &self,
        attempt: &Attempt,
        request: ReadRequest,
        timeout: Duration,
    ) -> Result<ReadStream, Error> {
        self.read_admitted(attempt, request, Admission::new(timeout)?, false)
    }

    /// Enqueue a subsequent-window continuation read with bounded continuation priority.
    /// Callers must only use this after a prior window for the same transfer drained cleanly.
    pub fn read_continuation(
        &self,
        attempt: &Attempt,
        request: ReadRequest,
        timeout: Duration,
    ) -> Result<ReadStream, Error> {
        self.read_admitted(attempt, request, Admission::new(timeout)?, true)
    }

    /// Wait for room in the host queue within the original call deadline.
    /// Intended for producers with an existing bound on their concurrent work.
    pub async fn read_when_ready(
        &self,
        attempt: &Attempt,
        request: ReadRequest,
        timeout: Duration,
    ) -> Result<ReadStream, Error> {
        let admission = self
            .runtime
            .wait_for_admission(attempt, false, timeout)
            .await?;
        self.read_admitted(attempt, request, admission, false)
    }

    /// Wait for room in the host queue and schedule a subsequent-window continuation read
    /// with bounded continuation priority. Callers must only use this after a prior window
    /// for the same transfer drained cleanly.
    pub async fn read_continuation_when_ready(
        &self,
        attempt: &Attempt,
        request: ReadRequest,
        timeout: Duration,
    ) -> Result<ReadStream, Error> {
        let admission = self
            .runtime
            .wait_for_admission(attempt, false, timeout)
            .await?;
        self.read_admitted(attempt, request, admission, true)
    }

    fn read_admitted(
        &self,
        attempt: &Attempt,
        mut request: ReadRequest,
        admission: Admission,
        continuation: bool,
    ) -> Result<ReadStream, Error> {
        let deadline = admission.deadline;
        request.invocation = Some(attempt.invocation()).into();
        ReadValidator::new(&request)?;
        let cancelled = CancellationToken::new();
        let (send, receive) = mpsc::channel(1);
        let (lease_tx, lease) = tokio::sync::watch::channel(None);
        let progress_attempt = attempt.clone();
        let completion = self.runtime.launch(
            attempt.clone(),
            admission,
            cancelled.clone(),
            false,
            continuation,
            move |client, invocation, options| async move {
                request.invocation = Some(invocation.clone()).into();
                let mut validator = ReadValidator::new(&request)?;
                lease_tx.send_replace(Some(invocation.clone()));
                let mut stream = client.read_with_options(request, options).await?;
                loop {
                    // Reserve before reading: at most one frame is queued locally.
                    // The SDK's explicit credit separately caps wire production at 8.
                    let permit = send.reserve().await.map_err(|_| Error::Cancelled)?;
                    match stream.message().await? {
                        Some(frame) => {
                            let frame = frame.to_owned_message();
                            validator.accept(&frame).map_err(protocol)?;
                            if let Some(value) = frame.progress.as_option() {
                                progress_attempt.publish_progress(|sink| {
                                    sink.accept(&invocation, value, true)
                                })?;
                            }
                            permit.send(frame);
                        }
                        None => {
                            validator.finish().map_err(protocol)?;
                            return Ok(());
                        }
                    }
                }
            },
        )?;
        Ok(FrameStream {
            sequence: |frame: &ReadFrame| frame.sequence,
            idle_timeout: None,
            runtime: self.runtime.clone(),
            attempt: attempt.clone(),
            cancelled,
            receive,
            completion: Some(completion),
            job_result: None,
            terminal: None,
            previous: None,
            lease,
            deadline,
        })
    }
}

/// Dropping a stream cancels its worker. `cancel_and_wait` also waits for its
/// remote lease cleanup and, if it fails, process reaping. Host/PluginHandle
/// close always waits for all workers.
pub type ReadStream = FrameStream<ReadFrame>;
pub type DiscoveryStream = FrameStream<DiscoveryFrame>;

pub struct FrameStream<F> {
    sequence: fn(&F) -> u64,
    // Listings can outlive a page's RPC budget while the consumer applies backpressure.
    idle_timeout: Option<Duration>,
    runtime: Arc<Runtime>,
    attempt: Attempt,
    cancelled: CancellationToken,
    receive: mpsc::Receiver<F>,
    completion: Option<oneshot::Receiver<Result<(), Error>>>,
    job_result: Option<Result<(), Error>>,
    terminal: Option<Result<(), Error>>,
    previous: Option<u64>,
    lease: tokio::sync::watch::Receiver<Option<Invocation>>,
    deadline: Instant,
}
impl<F> Drop for FrameStream<F> {
    fn drop(&mut self) {
        self.cancelled.cancel();
    }
}
impl<F> FrameStream<F> {
    async fn wait_job(&mut self) -> Result<(), Error> {
        if self.job_result.is_none() {
            let result = match self.completion.as_mut() {
                Some(completion) => completion.await.unwrap_or(Err(Error::WorkerStopped)),
                None => Err(Error::WorkerStopped),
            };
            self.completion.take();
            // Store before waiting for reaping so a cancelled caller can await
            // cleanup again without losing or bypassing this worker result.
            self.job_result = Some(result);
        }
        self.runtime
            .finish_call(
                self.job_result
                    .as_ref()
                    .expect("completed plugin worker")
                    .clone(),
            )
            .await
    }
    pub async fn message(&mut self) -> Result<Option<F>, Error> {
        if let Some(terminal) = &self.terminal {
            return terminal.clone().map(|_| None);
        }
        let result = self.next().await;
        match &result {
            Ok(None) => self.terminal = Some(Ok(())),
            Err(error) => {
                self.cancelled.cancel();
                self.terminal = Some(Err(error.clone()));
            }
            Ok(Some(_)) => {}
        }
        result
    }
    async fn next(&mut self) -> Result<Option<F>, Error> {
        self.attempt.ensure_current()?;
        let deadline = match self.idle_timeout {
            Some(timeout) => Instant::now()
                .checked_add(timeout)
                .ok_or(Error::Invalid("discovery idle timeout overflow"))?,
            None => self.deadline,
        };
        if let Some(sequence) = self.previous {
            let invocation = self.lease.borrow().clone().ok_or(Error::WorkerStopped)?;
            let client = self.runtime.client()?;
            self.runtime
                .select(&self.attempt, &self.cancelled, Some(deadline), async {
                    client
                        .acknowledge_with_options(
                            AcknowledgeRequest {
                                invocation: Some(invocation).into(),
                                sequence,
                                ..Default::default()
                            },
                            options(deadline),
                        )
                        .await?;
                    Ok(())
                })
                .await?;
            // Keep this until the RPC completes: cancellation and retry only
            // repeat a cumulative ACK and cannot accidentally skip credit.
            self.previous = None;
        }
        let runtime = self.runtime.clone();
        let frame = runtime
            .select(&self.attempt, &self.cancelled, Some(deadline), async {
                Ok(self.receive.recv().await)
            })
            .await?;
        self.attempt.ensure_current()?;
        match frame {
            Some(frame) => {
                self.previous = Some((self.sequence)(&frame));
                Ok(Some(frame))
            }
            None => {
                self.wait_job().await?;
                Ok(None)
            }
        }
    }
    pub async fn cancel_and_wait(&mut self) -> Result<(), Error> {
        self.cancelled.cancel();
        self.receive.close();
        let result = self.wait_job().await;
        if self.terminal.is_none() || result.as_ref().is_err_and(Error::has_cleanup) {
            self.terminal = Some(Err(result.clone().err().unwrap_or(Error::Cancelled)));
        }
        match result {
            Err(Error::Cancelled) => Ok(()),
            other => other,
        }
    }
}
