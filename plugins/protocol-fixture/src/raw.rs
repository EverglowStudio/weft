//! Deliberately bypasses SDK validation to exercise the host's wire boundary.
use crate::Fixture;
use connectrpc::{RequestContext, Response, ServiceRequest, ServiceResult};
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    service::TowerToHyperService,
};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use weft_plugin_sdk::*;

struct Raw {
    fixture: Fixture,
    stop: CancellationToken,
    leases: AtomicU64,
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
            manifest.protocol_version += 1;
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
        Ok(Response::new(invocation))
    }
    async fn discover(
        &self,
        _: RequestContext,
        request: ServiceRequest<'_, DiscoverRequest>,
    ) -> ServiceResult<DiscoverResponse> {
        let mut request = request.to_owned_message();
        let call = self.call(&request.invocation);
        if self.fixture.mode == "page" {
            request.page_size = 129;
        }
        Ok(Response::new(self.fixture.discover(call, request).await?))
    }
    async fn resolve(
        &self,
        _: RequestContext,
        request: ServiceRequest<'_, ResolveRequest>,
    ) -> ServiceResult<ResolveResponse> {
        let request = request.to_owned_message();
        Ok(Response::new(
            self.fixture
                .resolve(self.call(&request.invocation), request)
                .await?,
        ))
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
    async fn read(
        &self,
        _: RequestContext,
        request: ServiceRequest<'_, ReadRequest>,
    ) -> ServiceResult<PluginStream> {
        let request = request.to_owned_message();
        Ok(Response::new(
            self.fixture
                .read(self.call(&request.invocation), request)
                .await?,
        ))
    }
    async fn acknowledge(
        &self,
        _: RequestContext,
        _: ServiceRequest<'_, AcknowledgeRequest>,
    ) -> ServiceResult<Empty> {
        Ok(Response::new(Empty::default()))
    }
    async fn cancel(
        &self,
        _: RequestContext,
        _: ServiceRequest<'_, Invocation>,
    ) -> ServiceResult<Empty> {
        self.fixture.mark("cancel");
        match self.fixture.mode.as_str() {
            "cancel-error" => Err(ConnectError::unavailable("fixture cancellation failed")),
            "cancel-canceled" => Err(ConnectError::canceled("fixture cancellation refused")),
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
            "stubborn" | "cancel-error" | "cancel-canceled" | "cancel-timeout"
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
