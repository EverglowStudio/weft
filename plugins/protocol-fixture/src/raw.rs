//! Deliberately bypasses SDK validation to exercise the host's wire boundary.
use crate::Fixture;
use connectrpc::{RequestContext, Response, ServiceRequest, ServiceResult};
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    service::TowerToHyperService,
};
use std::collections::HashMap;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};
use weft_plugin_sdk::*;

struct Raw {
    fixture: Fixture,
    stop: CancellationToken,
    leases: AtomicU64,
    observations: Mutex<HashMap<u64, RawObservation>>,
}
#[derive(Clone, Default)]
struct RawObservation {
    finished: CancellationToken,
    acknowledged: CancellationToken,
}

fn progress(stage_instance: u64, completed: u64) -> Progress {
    Progress {
        stage_instance,
        phase: ProgressPhase::Resolve.into(),
        unit: ProgressUnit::Items.into(),
        completed,
        total: Some(3),
        total_kind: ProgressTotalKind::Exact.into(),
        stage_state: ProgressStageState::Running.into(),
        ..Default::default()
    }
}

#[allow(refining_impl_trait)]
impl PluginService for Raw {
    async fn handshake(
        &self,
        _: RequestContext,
        _: ServiceRequest<'_, Hello>,
    ) -> ServiceResult<Manifest> {
        let mut manifest = self.fixture.manifest();
        manifest.instance_id = "adversarial-fixture-instance".into();
        if self.fixture.mode == "version" {
            manifest.protocol_version = PROTOCOL_VERSION - 1;
        }
        Ok(Response::new(manifest))
    }
    async fn open(
        &self,
        _: RequestContext,
        request: ServiceRequest<'_, Invocation>,
    ) -> ServiceResult<Invocation> {
        let mut invocation = request.to_owned_message();
        invocation.lease_id = self.leases.fetch_add(1, Ordering::Relaxed);
        let mut active = self.observations.lock().unwrap();
        active.insert(invocation.lease_id, RawObservation::default());
        Ok(Response::new(invocation))
    }
    async fn observe_progress(
        &self,
        _: RequestContext,
        request: ServiceRequest<'_, Invocation>,
    ) -> ServiceResult<connectrpc::ServiceStream<ProgressFrame>> {
        let invocation = request.to_owned_message();
        let observation = self
            .observations
            .lock()
            .unwrap()
            .get(&invocation.lease_id)
            .cloned()
            .unwrap();
        let finished = observation.finished;
        let mode = self.fixture.mode.clone();
        let stream: connectrpc::ServiceStream<ProgressFrame> = Box::pin(
            async_stream::try_stream! {
                let mut binding = invocation.clone();
                if mode == "progress-binding" { binding.lease_id += 1; }
                if mode == "progress-oversize" { binding.request_id = "x".repeat(MAX_PROGRESS_BYTES + 1); }
                yield ProgressFrame { invocation: Some(binding).into(), ..Default::default() };
                if mode == "read-timeout-tail" {
                    finished.cancelled().await;
                    Err(ConnectError::deadline_exceeded("fixture observation deadline"))?;
                }
                if mode == "progress-loss" { return; }
                if mode == "progress-stall" { std::future::pending::<()>().await; }
                if mode == "cache-stats-regress" {
                    yield ProgressFrame {
                        invocation: Some(invocation.clone()).into(),
                        sequence: 1,
                        progress: Some(progress(1, 1)).into(),
                        cache_stats: Some(CacheStats {
                            cache_hits: 10,
                            cache_misses: 3,
                            cache_evictions: 2,
                            cold_rebuilds: 1,
                            cache_entries: 4,
                            cache_bytes: 4096,
                            sample_revision: 1,
                            ..Default::default()
                        }).into(),
                        ..Default::default()
                    };
                    finished.cancelled().await;
                    yield ProgressFrame {
                        invocation: Some(invocation).into(),
                        sequence: 2,
                        finished: true,
                        cache_stats: Some(CacheStats {
                            cache_hits: 4,
                            cache_misses: 3,
                            cache_evictions: 2,
                            cold_rebuilds: 1,
                            cache_entries: 1,
                            cache_bytes: 1024,
                            sample_revision: 2,
                            ..Default::default()
                        }).into(),
                        ..Default::default()
                    };
                    return;
                }
                if mode == "cache-stats-stale-rev" {
                    yield ProgressFrame {
                        invocation: Some(invocation.clone()).into(),
                        sequence: 1,
                        progress: Some(progress(1, 1)).into(),
                        cache_stats: Some(CacheStats {
                            cache_hits: 10,
                            cache_misses: 3,
                            cache_evictions: 2,
                            cold_rebuilds: 1,
                            cache_entries: 4,
                            cache_bytes: 4096,
                            sample_revision: 5,
                            ..Default::default()
                        }).into(),
                        ..Default::default()
                    };
                    yield ProgressFrame {
                        invocation: Some(invocation.clone()).into(),
                        sequence: 2,
                        progress: Some(progress(1, 2)).into(),
                        cache_stats: Some(CacheStats {
                            cache_hits: 10,
                            cache_misses: 3,
                            cache_evictions: 2,
                            cold_rebuilds: 1,
                            cache_entries: 99,
                            cache_bytes: 99_999,
                            sample_revision: 3,
                            ..Default::default()
                        }).into(),
                        ..Default::default()
                    };
                    finished.cancelled().await;
                    yield ProgressFrame {
                        invocation: Some(invocation).into(),
                        sequence: 3,
                        finished: true,
                        cache_stats: Some(CacheStats {
                            cache_hits: 10,
                            cache_misses: 3,
                            cache_evictions: 2,
                            cold_rebuilds: 1,
                            cache_entries: 2,
                            cache_bytes: 2048,
                            sample_revision: 6,
                            ..Default::default()
                        }).into(),
                        ..Default::default()
                    };
                    return;
                }
                if mode.starts_with("progress-cancel-") {
                    yield ProgressFrame { invocation: Some(invocation.clone()).into(), sequence: 1,
                        progress: Some(progress(1, 1)).into(), ..Default::default() };
                    finished.cancelled().await;
                    let sequence = if mode == "progress-cancel-tail-error" { 2 } else {
                        // This ordinary tail must be checked without publishing count 2
                        // after the test cancels the very same Attempt.
                        yield ProgressFrame { invocation: Some(invocation.clone()).into(), sequence: 2,
                            progress: Some(progress(1, 2)).into(), ..Default::default() };
                        3
                    };
                    if mode == "progress-cancel-missing" { return; }
                    let mut terminal = ProgressFrame { invocation: Some(invocation.clone()).into(),
                        sequence, finished: true, ..Default::default() };
                    match mode.as_str() {
                        "progress-cancel-invalid" | "progress-cancel-tail-error" => {
                            let mut invalid = progress(1, 3);
                            invalid.phase = 999.into();
                            yield ProgressFrame { invocation: Some(invocation.clone()).into(), sequence,
                                progress: Some(invalid).into(), ..Default::default() };
                            terminal.sequence = sequence + 1;
                        },
                        "progress-cancel-stale" => terminal.invocation.as_option_mut().unwrap().lease_id += 1,
                        _ => {},
                    }
                    yield terminal.clone();
                    if mode == "progress-cancel-duplicate-terminal" { yield terminal; }
                    if mode == "progress-cancel-after-terminal" {
                        yield ProgressFrame { invocation: Some(invocation).into(), sequence: 4,
                            progress: Some(progress(1, 3)).into(), ..Default::default() };
                    }
                    return;
                }
                if mode == "progress-stage-regression" {
                    for (sequence, stage) in [(1, 2), (2, 1)] {
                        yield ProgressFrame { invocation: Some(invocation.clone()).into(), sequence,
                            progress: Some(progress(stage, 1)).into(), ..Default::default() };
                    }
                    finished.cancelled().await;
                    yield ProgressFrame { invocation: Some(invocation).into(), sequence: 3,
                        finished: true, ..Default::default() };
                    return;
                }
                if matches!(mode.as_str(), "progress-late-observe" | "progress-late-read" | "progress-read-idle") {
                    let stage = if mode != "progress-late-read" {
                        // A real Read ACK proves the Host accepted its newer stage.
                        observation.acknowledged.cancelled().await;
                        1
                    } else { 2 };
                    yield ProgressFrame { invocation: Some(invocation.clone()).into(), sequence: 1,
                        progress: Some(progress(stage, 1)).into(), ..Default::default() };
                    finished.cancelled().await;
                    yield ProgressFrame { invocation: Some(invocation).into(), sequence: 2,
                        finished: true, ..Default::default() };
                    return;
                }
                // Make the malformed tail occur only after the business result and
                // original Cancel, so neither of those errors may be overwritten.
                if mode == "progress-tail-error" { finished.cancelled().await; }
                if matches!(mode.as_str(), "progress-invalid" | "progress-stale" | "progress-order" | "progress-dual-error" | "progress-tail-error") {
                    let mut identity = invocation.clone();
                    if mode == "progress-stale" { identity.attempt += 1; }
                    let value = Progress {
                        stage_instance: 1, phase: ProgressPhase::Resolve.into(), unit: ProgressUnit::Items.into(),
                        completed: 1, total: Some(2), total_kind: ProgressTotalKind::Exact.into(),
                        stage_state: ProgressStageState::Running.into(), ..Default::default()
                    };
                    let mut frame = ProgressFrame { invocation: Some(identity).into(), sequence: 1,
                        progress: Some(value).into(), ..Default::default() };
                    if matches!(mode.as_str(), "progress-invalid" | "progress-dual-error" | "progress-tail-error") { frame.progress.as_option_mut().unwrap().phase = 999.into(); }
                    yield frame.clone();
                    if mode == "progress-order" { yield frame; }
                }
                finished.cancelled().await;
                yield ProgressFrame { invocation: Some(invocation).into(), sequence: 2, finished: true, ..Default::default() };
            },
        );
        Ok(Response::new(stream))
    }
    async fn discover_stream(
        &self,
        _: RequestContext,
        request: ServiceRequest<'_, DiscoverRequest>,
    ) -> ServiceResult<DiscoveryStream> {
        let mut request = request.to_owned_message();
        let call = self.call(&request.invocation);
        let mut fixture = self.fixture.clone();
        if fixture.mode.starts_with("progress-cancel-") && request.describe_only {
            fixture.mark("resolve");
            std::future::pending::<()>().await;
        }
        if fixture.mode == "page" {
            request.page_size += 1;
            fixture.page_size = u64::from(request.page_size);
        }
        Ok(Response::new(fixture.discover_stream(call, request).await?))
    }
    async fn action(
        &self,
        _: RequestContext,
        _: ServiceRequest<'_, ActionRequest>,
    ) -> ServiceResult<ActionResponse> {
        Err(ConnectError::unimplemented(
            "fixture has no action capability",
        ))
    }
    async fn release(
        &self,
        _: RequestContext,
        _: ServiceRequest<'_, ReleaseRequest>,
    ) -> ServiceResult<Invocation> {
        Err(ConnectError::unimplemented("fixture retains no resources"))
    }
    async fn read(
        &self,
        _: RequestContext,
        request: ServiceRequest<'_, ReadRequest>,
    ) -> ServiceResult<PluginStream> {
        let request = request.to_owned_message();
        if matches!(
            self.fixture.mode.as_str(),
            "read-timeout" | "read-timeout-tail"
        ) {
            self.fixture.mark("read");
            let invocation = request.invocation.as_option().unwrap().clone();
            let observation = self
                .observations
                .lock()
                .unwrap()
                .get(&invocation.lease_id)
                .cloned()
                .unwrap();
            let fixture = self.fixture.clone();
            let offset = request.offset;
            let stream: PluginStream = Box::pin(async_stream::try_stream! {
                yield ReadFrame { invocation: Some(invocation).into(), sequence: 1,
                    offset, data: vec![0], ..Default::default() };
                // Reuse the real ACK to make the first frame observable before
                // the typed upstream failure, without adding a timing race.
                observation.acknowledged.cancelled().await;
                fixture.mark("read-timeout");
                Err(ConnectError::deadline_exceeded("fixture upstream read deadline"))?;
            });
            return Ok(Response::new(stream));
        }
        if matches!(
            self.fixture.mode.as_str(),
            "progress-late-observe" | "progress-late-read" | "progress-read-idle"
        ) {
            self.fixture.mark("read");
            let invocation = request.invocation.as_option().unwrap().clone();
            let observation = self
                .observations
                .lock()
                .unwrap()
                .get(&invocation.lease_id)
                .cloned()
                .unwrap();
            let late_read = self.fixture.mode == "progress-late-read";
            let idle = self.fixture.mode == "progress-read-idle";
            let stream: PluginStream = Box::pin(async_stream::try_stream! {
                if idle {
                    yield ReadFrame { invocation: Some(invocation.clone()).into(), sequence: 1,
                        progress: Some(progress(2, 1)).into(), ..Default::default() };
                    observation.acknowledged.cancelled().await;
                    yield ReadFrame { invocation: Some(invocation.clone()).into(), sequence: 2,
                        progress: Some(progress(2, 2)).into(), ..Default::default() };
                    std::future::pending::<()>().await;
                } else if late_read {
                    yield ReadFrame { invocation: Some(invocation.clone()).into(), sequence: 1,
                        offset: 0, data: vec![0], ..Default::default() };
                    // The reader only ACKs after its test saw Observe stage 2.
                    observation.acknowledged.cancelled().await;
                    yield ReadFrame { invocation: Some(invocation.clone()).into(), sequence: 2,
                        offset: 1, progress: Some(progress(1, 1)).into(), ..Default::default() };
                } else {
                    yield ReadFrame { invocation: Some(invocation.clone()).into(), sequence: 1,
                        offset: 0, progress: Some(progress(2, 1)).into(), ..Default::default() };
                    yield ReadFrame { invocation: Some(invocation.clone()).into(), sequence: 2,
                        offset: 0, data: vec![0], ..Default::default() };
                }
                yield ReadFrame { invocation: Some(invocation).into(), sequence: 3,
                    offset: 1, complete: true, ..Default::default() };
            });
            return Ok(Response::new(stream));
        }
        Ok(Response::new(
            self.fixture
                .read(self.call(&request.invocation), request)
                .await?,
        ))
    }
    async fn acknowledge(
        &self,
        _: RequestContext,
        request: ServiceRequest<'_, AcknowledgeRequest>,
    ) -> ServiceResult<Empty> {
        if request.sequence == 1
            && let Some(observation) = self
                .observations
                .lock()
                .unwrap()
                .get(&request.invocation.lease_id)
        {
            observation.acknowledged.cancel();
        }
        Ok(Response::new(Empty::default()))
    }
    async fn cancel(
        &self,
        _: RequestContext,
        request: ServiceRequest<'_, Invocation>,
    ) -> ServiceResult<Empty> {
        self.fixture.mark("cancel");
        // These failures deliberately leave Observe waiting for a finish that
        // never happens, unlike the original cancel-error/timeout fixtures.
        match self.fixture.mode.as_str() {
            "progress-cancel-no-finish-error" => {
                return Err(ConnectError::unavailable(
                    "fixture cancellation failed before finish",
                ));
            }
            "progress-cancel-no-finish-timeout" => return std::future::pending().await,
            _ => {}
        }
        if let Some(observation) = self.observations.lock().unwrap().remove(&request.lease_id) {
            observation.finished.cancel();
        }
        match self.fixture.mode.as_str() {
            "cancel-error"
            | "progress-dual-error"
            | "progress-tail-error"
            | "progress-cancel-tail-error" => {
                Err(ConnectError::unavailable("fixture cancellation failed"))
            }
            "cancel-canceled" => Err(ConnectError::canceled("fixture cancellation refused")),
            "read-timeout-tail" => Err(ConnectError::deadline_exceeded(
                "fixture cancellation deadline",
            )),
            "cancel-timeout" => std::future::pending().await,
            _ => Ok(Response::new(Empty::default())),
        }
    }
    async fn shutdown(
        &self,
        _: RequestContext,
        _: ServiceRequest<'_, Empty>,
    ) -> ServiceResult<Empty> {
        self.fixture.mark("shutdown");
        // Failed cancellation tests require the host to exhaust its grace
        // period and reap this child, not merely return after the control RPC.
        if !matches!(
            self.fixture.mode.as_str(),
            "stubborn"
                | "cancel-error"
                | "cancel-canceled"
                | "cancel-timeout"
                | "progress-cancel-no-finish-error"
                | "progress-cancel-no-finish-timeout"
        ) {
            self.stop.cancel();
        }
        Ok(Response::new(Empty::default()))
    }
}
impl Raw {
    fn call(&self, invocation: &Invocation) -> Call {
        Call {
            invocation: invocation.clone(),
            cancelled: self.stop.child_token(),
            progress: ProgressReporter::new(invocation.clone()).unwrap(),
        }
    }
}
pub async fn serve(
    listener: tokio::net::UnixListener,
    mut fixture: Fixture,
    stop: CancellationToken,
) -> std::io::Result<()> {
    fixture.mode = fixture.mode.trim_start_matches("wire-").to_owned();
    let raw = Raw {
        fixture,
        stop: stop.clone(),
        leases: AtomicU64::new(1),
        observations: Mutex::new(HashMap::new()),
    };
    let service =
        connectrpc::ConnectRpcService::new(Arc::new(raw).register(connectrpc::Router::new()));
    let mut connections = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            _ = stop.cancelled() => break,
            Some(_) = connections.join_next() => {},
            accepted = listener.accept(), if connections.len() < 4 => {
                let (stream, _) = accepted?;
                let service = service.clone();
                connections.spawn(async move {
                    let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new()).serve_connection(TokioIo::new(stream), TowerToHyperService::new(service)).await;
                });
            }
        }
    }
    connections.abort_all();
    while connections.join_next().await.is_some() {}
    Ok(())
}
