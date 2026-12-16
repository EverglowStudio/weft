use crate::*;
use connectrpc::{RequestContext, Response, ServiceRequest, ServiceResult};
use futures::{FutureExt, StreamExt};
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    service::TowerToHyperService,
};
use std::{
    collections::HashMap,
    future::Future,
    io,
    panic::AssertUnwindSafe,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::UnixListener,
    runtime::Handle,
    sync::{Notify, watch},
    task::JoinSet,
};
use tokio_util::task::{TaskTracker, task_tracker::TaskTrackerToken};

pub type PluginStream = connectrpc::ServiceStream<ReadFrame>;
pub type DiscoveryStream = connectrpc::ServiceStream<DiscoveryFrame>;
pub type UnixClient = PluginServiceClient<connectrpc::client::SharedHttp2Connection>;
const MAX_CONNECTIONS: usize = 8;

/// Per-lane capacity for an SDK server and provider-owned worker pools in this process.
pub fn process_slots() -> Result<usize, ConnectError> {
    match std::env::var_os(PLUGIN_SLOTS_ENV) {
        None => Ok(ProviderCapacity::DEFAULT.per_provider()),
        Some(value) => value
            .to_str()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|n| (1..=ProviderCapacity::MAX).contains(n))
            .ok_or_else(|| ConnectError::invalid_argument("invalid WEFT_PLUGIN_SLOTS")),
    }
}

/// Connect eagerly so startup failures are observed before registration.
pub async fn connect(path: impl AsRef<Path>) -> Result<UnixClient, ConnectError> {
    let uri: hyper::Uri = "http://weft.plugin"
        .parse()
        .expect("constant plugin authority");
    let connection =
        connectrpc::client::Http2Connection::connect_unix(path.as_ref().to_path_buf(), uri.clone())
            .await?
            .shared(16);
    let config = connectrpc::client::ClientConfig::new(uri)
        .with_default_max_message_size(MAX_CONTROL_BYTES)
        .with_default_element_memory_limit(MAX_CONTROL_BYTES * 2);
    Ok(PluginServiceClient::new(connection, config))
}

#[derive(Clone)]
pub struct Call {
    pub invocation: Invocation,
    pub cancelled: CancellationToken,
    pub progress: ProgressReporter,
}

impl Call {
    /// The host-selected public UUID validated at Open, or None for an anonymous call.
    pub fn account_ref(&self) -> Option<&str> {
        self.invocation.account_ref.as_deref()
    }
}

/// Read-only cumulative acknowledgements for a single Read lease. Observing
/// these never grants credit or changes the SDK's limit on emitted frames.
pub struct ReadCredit {
    consumed: watch::Receiver<u64>,
    cancelled: CancellationToken,
}

impl ReadCredit {
    /// Last sequence acknowledged by the host, initially zero.
    pub fn consumed(&self) -> u64 {
        *self.consumed.borrow()
    }

    /// Wait for an acknowledgement strictly beyond `sequence`, including one
    /// received before this wait started. Cancellation ends the wait.
    pub async fn wait_after(&mut self, sequence: u64) -> Result<u64, ConnectError> {
        let cancelled = || ConnectError::canceled("plugin call cancelled");
        tokio::select! {
            biased;
            _ = self.cancelled.cancelled() => Err(cancelled()),
            result = self.consumed.wait_for(|value| *value > sequence) => {
                result.map(|value| *value).map_err(|_| cancelled())
            }
        }
    }
}

// Attach the marker at the provider boundary, before SDK frame validation.
fn request_error(mut error: ConnectError) -> ConnectError {
    let detail = match error.code {
        ErrorCode::ResourceExhausted => {
            ErrorDetail::from_message(REQUEST_CAPACITY_DETAIL, &RequestCapacity::default())
        }
        ErrorCode::DataLoss => {
            ErrorDetail::from_message(REQUEST_DATA_LOSS_DETAIL, &RequestDataLoss::default())
        }
        _ => return error,
    };
    error.details.push(detail);
    error
}

/// Providers own their external I/O. Return lazy streams and stop any owned
/// background work when `Call::cancelled` fires or the returned future is dropped.
/// Join that work and release per-call resources in `Plugin::finish_call`.
/// The SDK owns wire validation, credit and transport shutdown, never ingest.
pub trait Plugin: Send + Sync + 'static {
    fn manifest(&self) -> Manifest;
    fn discover_stream(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> impl Future<Output = Result<DiscoveryStream, ConnectError>> + Send;
    /// Explicit, bounded provider action. Advertise the `action` capability to
    /// enable it. A transport error cannot prove that an external action was
    /// not sent; callers own durable fencing and reconciliation. The SDK and
    /// host never retry or replay an action automatically.
    fn action(
        &self,
        _call: Call,
        _request: ActionRequest,
    ) -> impl Future<Output = Result<ActionResponse, ConnectError>> + Send {
        std::future::ready(Err(ConnectError::unimplemented(
            "plugin action unavailable",
        )))
    }
    fn read(
        &self,
        call: Call,
        request: ReadRequest,
    ) -> impl Future<Output = Result<PluginStream, ConnectError>> + Send;

    /// Override to bound speculative work by this Read's actual host ACKs.
    fn read_with_credit(
        &self,
        call: Call,
        request: ReadRequest,
        _credit: ReadCredit,
    ) -> impl Future<Output = Result<PluginStream, ConnectError>> + Send {
        self.read(call, request)
    }

    /// Release retained resources when a described file will not be read.
    /// Match the original Describe lease and caller scope before releasing.
    fn release(
        &self,
        _call: Call,
        _request: ReleaseRequest,
    ) -> impl Future<Output = Result<(), ConnectError>> + Send {
        std::future::ready(Err(ConnectError::unimplemented(
            "plugin release unavailable",
        )))
    }

    /// Called exactly once for each started lease, after its provider future
    /// and stream have been dropped, on success, error, cancellation or close.
    /// The SDK owns and awaits this future independently of RPC observers.
    /// Return only after owned workers, children, pipes and scratch resources
    /// have finished cleanup; cancellation alone is not a cleanup failure.
    /// Providers with no additional asynchronous cleanup may use the default.
    fn finish_call(&self, _call: Call) -> impl Future<Output = Result<(), ConnectError>> + Send {
        std::future::ready(Ok(()))
    }

    /// Optional bounded, site-agnostic runtime cache counters for this plugin
    /// process instance. Return `None` when the plugin has no runtime cache.
    fn cache_stats(&self) -> Option<CacheStats> {
        None
    }
}

#[derive(Default)]
struct Credit {
    sent: u64,
    consumed: u64,
    read_acks: Option<watch::Sender<u64>>,
}
struct Active {
    listing: bool,
    operation: Option<String>,
    cancelled: CancellationToken,
    finished: CancellationToken,
    credit: Mutex<Credit>,
    changed: Notify,
    started: AtomicBool,
    progress: ProgressReporter,
    observed: AtomicBool,
}
type Key = (String, u64, u64);
#[derive(Default)]
struct Calls {
    active: HashMap<Key, Arc<Active>>,
    // One service-wide error prevents a removed failed lease from becoming a
    // successful late Cancel, without retaining a history of completed calls.
    failure: Option<ConnectError>,
}
impl Calls {
    fn cleanup_result(&self) -> Result<(), ConnectError> {
        self.failure.clone().map_or(Ok(()), Err)
    }
}
struct State {
    stop: CancellationToken,
    instance_id: String,
    calls: Mutex<Calls>,
    tracker: TaskTracker,
    next_lease: AtomicU64,
    // Serializes plugin.cache_stats() sampling with monotonic revision assignment
    // so concurrent streams can never assign a higher revision to an older sample.
    cache_stats_revision: Mutex<u64>,
}
impl State {
    fn sample_cache_stats<P: Plugin>(&self, plugin: &P) -> Option<CacheStats> {
        let mut revision = self
            .cache_stats_revision
            .lock()
            .expect("plugin cache stats sample lock");
        let mut stats = plugin.cache_stats()?;
        *revision = revision.saturating_add(1);
        stats.sample_revision = *revision;
        Some(stats)
    }
    fn cleanup_result(&self) -> Result<(), ConnectError> {
        self.calls
            .lock()
            .expect("plugin calls lock")
            .cleanup_result()
    }

    fn close(&self) {
        let mut calls = self.calls.lock().expect("plugin calls lock");
        self.stop.cancel();
        retire(&mut calls.active, |_, _| true);
        // Admission creates its tracker token under this same lock. Waiting
        // cannot miss a started call whose provider has not dropped yet.
        self.tracker.close();
    }
}
struct CallGuard<P: Plugin> {
    state: Arc<State>,
    plugin: Arc<P>,
    key: Key,
    active: Arc<Active>,
    runtime: Handle,
    _tracked: TaskTrackerToken,
}
impl<P: Plugin> Drop for CallGuard<P> {
    fn drop(&mut self) {
        self.active.cancelled.cancel();
        let state = self.state.clone();
        let plugin = self.plugin.clone();
        let key = self.key.clone();
        let active = self.active.clone();
        let call = self.call();
        // Register cleanup before this guard's tracker token drops. Neither a
        // lost RPC observer nor the transport abort deadline owns this task.
        drop(self.state.tracker.spawn_on(
            async move {
                // Wrap construction as well as polling: a provider may panic
                // before returning its future. Never expose the panic payload.
                let result = AssertUnwindSafe(async { plugin.finish_call(call).await })
                    .catch_unwind()
                    .await
                    .unwrap_or_else(|_| {
                        Err(ConnectError::internal("plugin call cleanup panicked"))
                    });
                let mut calls = state.calls.lock().expect("plugin calls lock");
                if let Err(error) = result {
                    calls.failure.get_or_insert(error);
                }
                calls.active.remove(&key);
                active.progress.close();
                active.finished.cancel();
            },
            &self.runtime,
        ));
    }
}
impl<P: Plugin> CallGuard<P> {
    fn call(&self) -> Call {
        Call {
            invocation: self.active.progress.invocation().clone(),
            cancelled: self.active.cancelled.clone(),
            progress: self.active.progress.clone(),
        }
    }
    fn read_credit(&self) -> ReadCredit {
        let mut credit = self.active.credit.lock().expect("plugin credit lock");
        let (sender, consumed) = watch::channel(credit.consumed);
        credit.read_acks = Some(sender);
        ReadCredit {
            consumed,
            cancelled: self.active.cancelled.clone(),
        }
    }
    async fn credit(&self, limit: u64) -> Result<(), ConnectError> {
        loop {
            let changed = self.active.changed.notified();
            {
                let credit = self.active.credit.lock().expect("plugin credit lock");
                if credit.sent - credit.consumed < limit {
                    return Ok(());
                }
            }
            tokio::select! {
                biased;
                _ = self.active.cancelled.cancelled() => return Err(ConnectError::canceled("plugin call cancelled")),
                _ = changed => {}
            }
        }
    }
}

struct StreamLease<P: Plugin, T> {
    // Fields drop in declaration order: release provider resources before the
    // call guard schedules asynchronous cleanup and eventual lease retirement.
    provider: connectrpc::ServiceStream<T>,
    call: CallGuard<P>,
}
impl<P: Plugin, T> Drop for StreamLease<P, T> {
    fn drop(&mut self) {
        // HTTP/2 may drop the response before a Cancel RPC arrives. Notify the
        // provider before its stream destructor runs on that path as well.
        self.call.active.cancelled.cancel();
    }
}

pub struct Server<P> {
    plugin: Arc<P>,
    manifest: Manifest,
    state: Arc<State>,
    slots: usize,
}
impl<P: Plugin> Server<P> {
    pub fn new(plugin: P) -> Result<Self, ConnectError> {
        let slots = process_slots()?;
        let mut manifest = plugin.manifest();
        manifest.instance_id = uuid::Uuid::now_v7().to_string();
        check_manifest(&manifest)?;
        let instance_id = manifest.instance_id.clone();
        Ok(Self {
            plugin: Arc::new(plugin),
            manifest,
            slots,
            state: Arc::new(State {
                stop: CancellationToken::new(),
                instance_id,
                calls: Mutex::new(Calls::default()),
                tracker: TaskTracker::new(),
                next_lease: AtomicU64::new(1),
                cache_stats_revision: Mutex::new(0),
            }),
        })
    }
    fn begin(
        &self,
        invocation: Option<&Invocation>,
        capability: &str,
    ) -> Result<CallGuard<P>, ConnectError> {
        self.begin_lane(invocation, capability, false)
    }
    fn begin_lane(
        &self,
        invocation: Option<&Invocation>,
        capability: &str,
        listing: bool,
    ) -> Result<CallGuard<P>, ConnectError> {
        if !self
            .manifest
            .capabilities
            .iter()
            .any(|value| value == capability)
        {
            return Err(ConnectError::unimplemented("plugin capability unavailable"));
        }
        let invocation =
            invocation.ok_or_else(|| ConnectError::invalid_argument("invocation required"))?;
        check_invocation(invocation)?;
        if invocation.instance_id != self.state.instance_id {
            return Err(ConnectError::aborted("plugin process instance changed"));
        }
        let key = (
            invocation.request_id.clone(),
            invocation.attempt,
            invocation.lease_id,
        );
        let calls = self.state.calls.lock().expect("plugin calls lock");
        calls.cleanup_result()?;
        if self.state.stop.is_cancelled() {
            return Err(ConnectError::unavailable("plugin is closing"));
        }
        let entry = calls
            .active
            .get(&key)
            .cloned()
            .ok_or_else(|| ConnectError::aborted("plugin invocation lease is not active"))?;
        check_echo(Some(invocation), entry.progress.invocation())?;
        if entry.listing != listing {
            return Err(ConnectError::failed_precondition(
                "incorrect discovery admission lane",
            ));
        }
        if entry.cancelled.is_cancelled() {
            return Err(ConnectError::aborted("plugin invocation was cancelled"));
        }
        if entry.started.swap(true, Ordering::AcqRel) {
            return Err(ConnectError::already_exists(
                "plugin invocation is already active",
            ));
        }
        Ok(CallGuard {
            state: self.state.clone(),
            plugin: self.plugin.clone(),
            key,
            active: entry,
            runtime: Handle::current(),
            _tracked: self.state.tracker.token(),
        })
    }

    /// The caller owns the socket directory and removes it after serve returns.
    /// Close stops requests and joins every connection, aborting stuck transport
    /// tasks after two seconds, then joins all accepted call cleanup. Cleanup
    /// failures remain ConnectError sources of the returned io::Error. Providers
    /// must not block a Tokio worker thread; the host owns forced process reaping.
    pub async fn serve(self, listener: UnixListener, stop: CancellationToken) -> io::Result<()> {
        let state = self.state.clone();
        let _stop_on_drop = state.stop.clone().drop_guard();
        // Each lane can hold a business stream and its progress observer per
        // lease. Leave room for credit, cancellation and process control.
        let max_streams = (2 * self.slots * 3 + 1) as u32;
        let server = Arc::new(self);
        let router = PluginServiceExt::register(server, connectrpc::Router::new());
        let service = connectrpc::ConnectRpcService::new(router)
            .with_limits(
                connectrpc::Limits::default()
                    .with_max_request_body_size(MAX_CONTROL_BYTES)
                    .with_max_message_size(MAX_CONTROL_BYTES)
                    .with_element_memory_limit(MAX_CONTROL_BYTES * 2),
            )
            .with_deadline_policy(connectrpc::DeadlinePolicy::new().with_enforce_on_streams(true));
        let mut connections = JoinSet::new();
        let result = loop {
            tokio::select! {
                biased;
                _ = stop.cancelled() => break Ok(()),
                _ = state.stop.cancelled() => break Ok(()),
                Some(_) = connections.join_next() => {},
                accepted = listener.accept(), if connections.len() < MAX_CONNECTIONS => {
                    let (stream, _) = match accepted { Ok(value) => value, Err(error) => break Err(error) };
                    let service = service.clone();
                    let cancelled = state.stop.clone();
                    connections.spawn(async move {
                        let mut builder = hyper::server::conn::http2::Builder::new(TokioExecutor::new());
                        builder.max_concurrent_streams(max_streams);
                        let connection = builder.serve_connection(TokioIo::new(stream), TowerToHyperService::new(service));
                        tokio::pin!(connection);
                        tokio::select! {
                            _ = &mut connection => {},
                            _ = cancelled.cancelled() => {
                                connection.as_mut().graceful_shutdown();
                                let _ = connection.await;
                            }
                        }
                    });
                }
            }
        };
        drop(listener);
        state.close();
        if tokio::time::timeout(Duration::from_secs(2), async {
            while connections.join_next().await.is_some() {}
        })
        .await
        .is_err()
        {
            connections.abort_all();
            while connections.join_next().await.is_some() {}
        }
        state.tracker.wait().await;
        state.cleanup_result().map_err(io::Error::other)?;
        result
    }
}

#[allow(refining_impl_trait)]
impl<P: Plugin> PluginService for Server<P> {
    async fn handshake(
        &self,
        _: RequestContext,
        request: ServiceRequest<'_, Hello>,
    ) -> ServiceResult<Manifest> {
        if request.protocol_version != PROTOCOL_VERSION {
            return Err(ConnectError::failed_precondition(
                "unsupported plugin protocol version",
            ));
        }
        Ok(Response::new(self.manifest.clone()))
    }
    async fn open(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, Invocation>,
    ) -> ServiceResult<Invocation> {
        let operation = operation(&context)?;
        let mut invocation = request.to_owned_message();
        check_invocation(&invocation)?;
        if invocation.instance_id != self.state.instance_id {
            return Err(ConnectError::aborted("plugin process instance changed"));
        }
        if invocation.lease_id != 0 {
            return Err(ConnectError::failed_precondition(
                "cannot open plugin invocation",
            ));
        }
        loop {
            let (pending, duplicate) = {
                let mut calls = self.state.calls.lock().expect("plugin calls lock");
                calls.cleanup_result()?;
                if self.state.stop.is_cancelled() {
                    return Err(ConnectError::unavailable("plugin is closing"));
                }
                let active = &mut calls.active;
                let duplicate = active.iter().any(|(key, active)| {
                    key.0 == invocation.request_id
                        && (key.1 > invocation.attempt
                            || (key.1 == invocation.attempt
                                && active.operation.as_deref() == operation))
                });
                let pending = if duplicate {
                    // A duplicate must not revoke a live call. Once that call
                    // is retiring, wait for real cleanup before the refusal.
                    let pending: Vec<_> = active
                        .iter()
                        .filter(|(key, entry)| {
                            key.0 == invocation.request_id && entry.cancelled.is_cancelled()
                        })
                        .map(|(_, entry)| entry.clone())
                        .collect();
                    if pending.is_empty() {
                        return Err(ConnectError::aborted("duplicate or stale plugin attempt"));
                    }
                    pending
                } else {
                    retire(active, |key, _| {
                        key.0 == invocation.request_id && key.1 < invocation.attempt
                    })
                };
                if pending.is_empty() {
                    let listing = invocation.discovery_listing;
                    if active
                        .values()
                        .filter(|entry| entry.listing == listing)
                        .count()
                        >= self.slots
                    {
                        return Err(request_error(ConnectError::resource_exhausted(
                            "plugin execution slots exhausted",
                        )));
                    }
                    invocation.lease_id = self
                        .state
                        .next_lease
                        .fetch_update(Ordering::AcqRel, Ordering::Acquire, |value| {
                            value.checked_add(1)
                        })
                        .map_err(|_| {
                            ConnectError::resource_exhausted("plugin lease sequence exhausted")
                        })?;
                    active.insert(
                        (
                            invocation.request_id.clone(),
                            invocation.attempt,
                            invocation.lease_id,
                        ),
                        Arc::new(Active {
                            listing,
                            operation: operation.map(str::to_owned),
                            cancelled: self.state.stop.child_token(),
                            finished: CancellationToken::new(),
                            credit: Mutex::new(Credit::default()),
                            changed: Notify::new(),
                            started: AtomicBool::new(false),
                            progress: ProgressReporter::new(invocation.clone())?,
                            observed: AtomicBool::new(false),
                        }),
                    );
                    return Ok(Response::new(invocation));
                }
                (pending, duplicate)
            };
            // Reusing a slot waits for provider drop and asynchronous cleanup.
            // Lost waiters do not own or cancel that cleanup.
            for previous in pending {
                previous.finished.cancelled().await;
            }
            self.state.cleanup_result()?;
            if duplicate {
                return Err(ConnectError::aborted("duplicate or stale plugin attempt"));
            }
        }
    }
    async fn observe_progress(
        &self,
        _: RequestContext,
        request: ServiceRequest<'_, Invocation>,
    ) -> ServiceResult<connectrpc::ServiceStream<ProgressFrame>> {
        let invocation = request.to_owned_message();
        check_invocation(&invocation)?;
        if invocation.lease_id == 0 || invocation.instance_id != self.state.instance_id {
            return Err(ConnectError::aborted("progress invocation is not bound"));
        }
        let active = {
            let calls = self.state.calls.lock().expect("plugin calls lock");
            calls.cleanup_result()?;
            let active = calls
                .active
                .get(&(
                    invocation.request_id.clone(),
                    invocation.attempt,
                    invocation.lease_id,
                ))
                .cloned()
                .ok_or_else(|| ConnectError::aborted("progress lease is not active"))?;
            check_echo(Some(&invocation), active.progress.invocation())?;
            if active.cancelled.is_cancelled() {
                return Err(ConnectError::aborted("progress lease is retiring"));
            }
            if active.observed.swap(true, Ordering::AcqRel) {
                return Err(ConnectError::already_exists(
                    "progress lease already observed",
                ));
            }
            active
        };
        let mut latest = active.progress.subscribe();
        let plugin = self.plugin.clone();
        let state = self.state.clone();
        let stream: connectrpc::ServiceStream<ProgressFrame> =
            Box::pin(async_stream::try_stream! {
                // The stream owns no cancellation guard, admission slot or task.
                let binding = ProgressFrame {
                    invocation: Some(invocation.clone()).into(),
                    cache_stats: state.sample_cache_stats(&*plugin).into(),
                    ..Default::default()
                };
                check_progress_frame(&binding, &invocation)?;
                yield binding;
                let mut next = tokio::time::Instant::now();
                loop {
                    tokio::select! {
                        biased;
                        _ = active.finished.cancelled() => break,
                        _ = tokio::time::sleep_until(next) => {},
                    }
                    let frame = latest.borrow_and_update().clone();
                    if let Some(mut frame) = frame {
                        frame.cache_stats = state.sample_cache_stats(&*plugin).into();
                        check_progress_frame(&frame, &invocation)?;
                        yield frame;
                        next = tokio::time::Instant::now() + PROGRESS_INTERVAL;
                    }
                    tokio::select! {
                        biased;
                        _ = active.finished.cancelled() => break,
                        changed = latest.changed() => { if changed.is_err() { break; } },
                    }
                }
                tokio::time::sleep_until(next).await;
                let mut terminal = active.progress.finished_frame()?;
                terminal.cache_stats = state.sample_cache_stats(&*plugin).into();
                check_progress_frame(&terminal, &invocation)?;
                yield terminal;
            });
        Ok(Response::new(stream))
    }
    async fn discover_stream(
        &self,
        _: RequestContext,
        request: ServiceRequest<'_, DiscoverRequest>,
    ) -> ServiceResult<DiscoveryStream> {
        let request = request.to_owned_message();
        let mut validator = DiscoveryValidator::new(&request)?;
        check_discovery_support(&self.manifest, &request)?;
        let guard = self.begin_lane(
            request.invocation.as_option(),
            "discover",
            !request.describe_only,
        )?;
        let call = guard.call();
        let provider = {
            let work = self.plugin.discover_stream(call.clone(), request);
            tokio::pin!(work);
            let cancel_before_drop = call.cancelled.clone().drop_guard();
            let stream = tokio::select! { biased;
                _ = call.cancelled.cancelled() => return Err(ConnectError::canceled("discovery cancelled")),
                result = &mut work => result.map_err(request_error)?,
            };
            drop(cancel_before_drop.disarm());
            stream
        };
        let lease = StreamLease {
            provider,
            call: guard,
        };
        let stream: DiscoveryStream = Box::pin(async_stream::try_stream! {
            let mut lease = lease;
            let mut final_batch = false;
            loop {
                if !final_batch { lease.call.credit(1).await?; }
                let frame = tokio::select! { biased;
                    _ = lease.call.active.cancelled.cancelled() => Err(ConnectError::canceled("discovery cancelled")),
                    frame = lease.provider.next() => Ok(frame),
                }?;
                let Some(frame) = frame else { validator.finish()?; break };
                let frame = frame.map_err(request_error)?;
                validator.accept(&frame)?;
                final_batch = frame.r#final;
                lease.call.active.credit.lock().expect("plugin credit lock").sent = frame.sequence;
                yield frame;
            }
        });
        Ok(Response::new(stream))
    }
    async fn action(
        &self,
        _: RequestContext,
        request: ServiceRequest<'_, ActionRequest>,
    ) -> ServiceResult<ActionResponse> {
        let request = request.to_owned_message();
        check_action_request(&request)?;
        let guard = self.begin(request.invocation.as_option(), "action")?;
        let call = guard.call();
        let expected = call.invocation.clone();
        let response = tokio::select! {
            biased;
            _ = call.cancelled.cancelled() => return Err(ConnectError::canceled("plugin call cancelled")),
            result = self.plugin.action(call.clone(), request) => result.map_err(request_error)?
        };
        check_action_response(&response)?;
        check_echo(response.invocation.as_option(), &expected)?;
        Ok(Response::new(response))
    }
    async fn release(
        &self,
        _: RequestContext,
        request: ServiceRequest<'_, ReleaseRequest>,
    ) -> ServiceResult<Invocation> {
        let request = request.to_owned_message();
        check_release_request(&request)?;
        let guard = self.begin(request.invocation.as_option(), "discover")?;
        let call = guard.call();
        tokio::select! {
            biased;
            _ = call.cancelled.cancelled() => return Err(ConnectError::canceled("plugin call cancelled")),
            result = self.plugin.release(call.clone(), request) => result.map_err(request_error)?
        }
        Ok(Response::new(call.invocation))
    }
    async fn read(
        &self,
        _: RequestContext,
        request: ServiceRequest<'_, ReadRequest>,
    ) -> ServiceResult<PluginStream> {
        let request = request.to_owned_message();
        let mut validator = ReadValidator::new(&request)?;
        let guard = self.begin(request.invocation.as_option(), "read")?;
        let call = guard.call();
        let stream = {
            let provider = self
                .plugin
                .read_with_credit(call.clone(), request, guard.read_credit());
            tokio::pin!(provider);
            // Select only borrows the future. Declared after its pinned owner,
            // this guard cancels before provider drop, including RPC drop.
            let cancel_before_drop = call.cancelled.clone().drop_guard();
            let stream = tokio::select! {
                biased;
                _ = call.cancelled.cancelled() => return Err(ConnectError::canceled("plugin call cancelled")),
                result = &mut provider => result.map_err(request_error)?
            };
            // A live stream transfers to the original ReadLease without
            // cancellation or another suspension point in between.
            drop(cancel_before_drop.disarm());
            stream
        };
        // Own both values before constructing the lazy output, so dropping an
        // output that has never been polled follows the same cleanup order.
        let lease = StreamLease {
            provider: stream,
            call: guard,
        };
        let output: PluginStream = Box::pin(async_stream::try_stream! {
            let mut lease = lease;
            let mut complete = false;
            let mut progress_at: Option<tokio::time::Instant> = None;
            loop {
                if !complete { lease.call.credit(MAX_IN_FLIGHT as u64).await?; }
                let frame = tokio::select! {
                    biased;
                    _ = lease.call.active.cancelled.cancelled() => Err(ConnectError::canceled("plugin call cancelled")),
                    frame = lease.provider.next() => Ok(frame)
                }?;
                let Some(frame) = frame else { validator.finish()?; break; };
                let frame = frame.map_err(request_error)?;
                validator.accept(&frame)?;
                if let Some(value) = frame.progress.as_option() {
                    if progress_at.is_some_and(|at| at.elapsed() < PROGRESS_INTERVAL) {
                        Err(ConnectError::resource_exhausted("read progress exceeds 4 Hz"))?;
                    }
                    lease.call.active.progress.read(value.clone())?;
                    progress_at = Some(tokio::time::Instant::now());
                }
                complete = frame.complete;
                lease.call.active.credit.lock().expect("plugin credit lock").sent = frame.sequence;
                yield frame;
            }
        });
        Ok(Response::new(output))
    }
    async fn acknowledge(
        &self,
        _: RequestContext,
        request: ServiceRequest<'_, AcknowledgeRequest>,
    ) -> ServiceResult<Empty> {
        let request = request.to_owned_message();
        check_control(&request)?;
        let invocation = request
            .invocation
            .as_option()
            .ok_or_else(|| ConnectError::invalid_argument("invocation required"))?;
        check_invocation(invocation)?;
        if invocation.instance_id != self.state.instance_id {
            return Err(ConnectError::aborted("plugin process instance changed"));
        }
        let active = self
            .state
            .calls
            .lock()
            .expect("plugin calls lock")
            .active
            .get(&(
                invocation.request_id.clone(),
                invocation.attempt,
                invocation.lease_id,
            ))
            .cloned();
        // The final frame may have been followed by EOF and guard cleanup.
        if let Some(active) = active {
            check_echo(Some(invocation), active.progress.invocation())?;
            let mut credit = active.credit.lock().expect("plugin credit lock");
            if request.sequence > credit.sent || request.sequence < credit.consumed {
                return Err(ConnectError::out_of_range(
                    "invalid cumulative plugin credit",
                ));
            }
            if request.sequence > credit.consumed {
                credit.consumed = request.sequence;
                // Publish under the same lock so concurrent ACKs cannot be
                // observed out of order. The transport keeps its own wakeup.
                if let Some(acks) = &credit.read_acks
                    && acks.send(request.sequence).is_err()
                {
                    credit.read_acks = None;
                }
            }
            drop(credit);
            active.changed.notify_one();
        }
        Ok(Response::new(Empty::default()))
    }
    async fn cancel(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, Invocation>,
    ) -> ServiceResult<Empty> {
        let operation = operation(&context)?;
        let invocation = request.to_owned_message();
        check_invocation(&invocation)?;
        if invocation.instance_id != self.state.instance_id {
            return Err(ConnectError::aborted("plugin process instance changed"));
        }
        let pending = {
            let mut calls = self.state.calls.lock().expect("plugin calls lock");
            retire(&mut calls.active, |key, active| {
                key.0 == invocation.request_id
                    && key.1 == invocation.attempt
                    && active.progress.invocation().account_ref == invocation.account_ref
                    && if invocation.lease_id == 0 {
                        active.operation.as_deref() == operation
                    } else {
                        key.2 == invocation.lease_id
                    }
            })
        };
        for previous in pending {
            previous.finished.cancelled().await;
        }
        self.state.cleanup_result()?;
        Ok(Response::new(Empty::default()))
    }
    async fn shutdown(
        &self,
        _: RequestContext,
        _: ServiceRequest<'_, Empty>,
    ) -> ServiceResult<Empty> {
        self.state.close();
        self.state.tracker.wait().await;
        self.state.cleanup_result()?;
        Ok(Response::new(Empty::default()))
    }
}

fn operation(context: &RequestContext) -> Result<Option<&str>, ConnectError> {
    let Some(value) = context.headers().get(OPERATION_HEADER) else {
        return Ok(None);
    };
    let value = value
        .to_str()
        .map_err(|_| ConnectError::invalid_argument("invalid operation ID"))?;
    if value.len() != 64 || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(ConnectError::invalid_argument("invalid operation ID"));
    }
    Ok(Some(value))
}

fn retire(
    active: &mut HashMap<Key, Arc<Active>>,
    matches: impl Fn(&Key, &Active) -> bool,
) -> Vec<Arc<Active>> {
    let mut pending = Vec::new();
    active.retain(|key, entry| {
        if !matches(key, entry) {
            return true;
        }
        entry.cancelled.cancel();
        if entry.started.load(Ordering::Acquire) {
            pending.push(entry.clone());
            true
        } else {
            entry.progress.close();
            entry.finished.cancel();
            false
        }
    });
    pending
}

#[cfg(test)]
#[path = "runtime_contract.rs"]
mod contract;
