//! The generated Connect dispatcher and direct clients share the same Rust service.
use crate::{client::Client, proto::weft::v1::*, service::Owner};
use connectrpc::{
    ConnectError, RequestContext, Response, ServiceRequest, ServiceResult, ServiceStream,
};
use std::sync::Arc;

#[derive(Clone)]
pub enum Handler {
    Owner {
        owner: Arc<Owner>,
        allow_proxy: bool,
    },
    /// The bridge only holds a client; remote routing headers must reach the daemon through local IPC.
    Client(Client),
}
impl Handler {
    pub(crate) fn require_local(&self, ctx: &RequestContext) -> Result<(), ConnectError> {
        if matches!(
            self,
            Self::Owner {
                allow_proxy: false,
                ..
            }
        ) || (ctx.header("x-weft-remote").is_some() || ctx.header("x-weft-pair").is_some())
        {
            return Err(ConnectError::permission_denied(
                "operation requires a local endpoint",
            ));
        }
        Ok(())
    }

    pub(crate) async fn client(&self, ctx: &RequestContext) -> Result<Client, ConnectError> {
        let client = match self {
            Self::Owner { owner, allow_proxy } => {
                if (ctx.header("x-weft-remote").is_some() || ctx.header("x-weft-pair").is_some())
                    && !allow_proxy
                {
                    return Err(ConnectError::permission_denied(
                        "remote routing requires a local endpoint",
                    ));
                }
                Client::direct(owner.clone())
            }
            Self::Client(client) => client.clone(),
        };
        if let Some(pair) = ctx.header("x-weft-pair") {
            if ctx.header("x-weft-remote").is_some() {
                return Err(ConnectError::invalid_argument("ambiguous target route"));
            }
            let value = pair
                .to_str()
                .map_err(|_| ConnectError::invalid_argument("invalid pairing route"))?;
            let parts: Vec<_> = value.split('/').collect();
            if parts.len() != 3 {
                return Err(ConnectError::invalid_argument("invalid pairing route"));
            }
            return client.via_pair(parts[0], parts[1], parts[2]).await;
        }
        match ctx.header("x-weft-remote") {
            None => Ok(client),
            Some(value) => client.via_remote(
                value
                    .to_str()
                    .map_err(|_| ConnectError::invalid_argument("invalid route"))?,
            ),
        }
    }
}
#[allow(refining_impl_trait)]
impl CounterService for Handler {
    async fn query(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, QueryRequest>,
    ) -> ServiceResult<CounterSnapshot> {
        let value = self
            .client(&ctx)
            .await?
            .query(request.delay_ms, remaining(&ctx))
            .await?;
        Ok(Response::new(value).with_header("x-weft-owner", "weft-rust"))
    }
    async fn add(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, AddRequest>,
    ) -> ServiceResult<CounterSnapshot> {
        let value = self
            .client(&ctx)
            .await?
            .add(request.command_id.to_string(), request.delta)
            .await?;
        Ok(Response::new(value))
    }
    async fn echo(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, EchoRequest>,
    ) -> ServiceResult<EchoResponse> {
        let data = self.client(&ctx).await?.echo(request.data.to_vec()).await?;
        Ok(Response::new(EchoResponse {
            data: data.into(),
            ..Default::default()
        }))
    }
    async fn watch(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, WatchRequest>,
    ) -> ServiceResult<ServiceStream<CounterSnapshot>> {
        let stream = self
            .client(&ctx)
            .await?
            .watch(remaining(&ctx), request.fail_after);
        Ok(Response::new(stream))
    }
    async fn replica_query(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, WorkspaceRequest>,
    ) -> ServiceResult<ReplicaSnapshot> {
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .replica_query(&request.workspace_id)
                .await?,
        ))
    }
    async fn replica_add(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, ReplicaAddRequest>,
    ) -> ServiceResult<ReplicaSnapshot> {
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .replica_add(
                    &request.workspace_id,
                    request.operation_id.to_string(),
                    request.delta,
                )
                .await?,
        ))
    }
    async fn replica_page(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, ReplicaPageRequest>,
    ) -> ServiceResult<ReplicaPage> {
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .replica_page(request.to_owned_message())
                .await?,
        ))
    }
    async fn replica_cursor(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, ReplicaCursorRequest>,
    ) -> ServiceResult<ReplicaCursor> {
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .replica_cursor(request.to_owned_message())
                .await?,
        ))
    }
    async fn replica_import(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, ReplicaImportRequest>,
    ) -> ServiceResult<ReplicaSnapshot> {
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .replica_import(request.to_owned_message())
                .await?,
        ))
    }
    async fn sync_configure(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, SyncConfigRequest>,
    ) -> ServiceResult<SyncStatus> {
        if matches!(
            self,
            Handler::Owner {
                allow_proxy: false,
                ..
            }
        ) || (ctx.header("x-weft-remote").is_some() || ctx.header("x-weft-pair").is_some())
        {
            return Err(ConnectError::permission_denied(
                "sync configuration requires a local endpoint",
            ));
        }
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .sync_configure(request.to_owned_message())
                .await?,
        ))
    }
    async fn replica_watch(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, WorkspaceRequest>,
    ) -> ServiceResult<ServiceStream<ReplicaSnapshot>> {
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .replica_watch(&request.workspace_id),
        ))
    }
    async fn sync_watch(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, WorkspaceRequest>,
    ) -> ServiceResult<ServiceStream<SyncStatus>> {
        Ok(Response::new(
            self.client(&ctx).await?.sync_watch(&request.workspace_id),
        ))
    }
}
fn remaining(ctx: &RequestContext) -> u32 {
    ctx.time_remaining()
        .map(|d| d.as_millis().clamp(1, u32::MAX as u128) as u32)
        .unwrap_or(0)
}
pub fn service(handler: Handler) -> connectrpc::ConnectRpcService<connectrpc::Router> {
    let handler = Arc::new(handler);
    let router = CounterServiceExt::register(handler.clone(), connectrpc::Router::new());
    let router =
        crate::proto::weft::documents::v1::DocumentServiceExt::register(handler.clone(), router);
    let router = crate::proto::weft::jobs::v1::JobServiceExt::register(handler, router);
    connectrpc::ConnectRpcService::new(router)
        .with_limits(
            connectrpc::Limits::default()
                .with_max_request_body_size(96 * 1024)
                .with_max_message_size(crate::documents::MAX_DOCUMENT_MESSAGE)
                .with_element_memory_limit(crate::documents::MAX_DOCUMENT_MEMORY),
        )
        .with_deadline_policy(connectrpc::DeadlinePolicy::new().with_enforce_on_streams(true))
}
