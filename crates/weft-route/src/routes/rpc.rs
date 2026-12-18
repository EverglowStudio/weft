use super::{AcquireRoute, CancellationToken, RouteEndpoint, RouteSelection, connect_error};
use crate::proto::weft::routes::v1::*;
use connectrpc::{
    Encodable, RequestContext, Response, ServiceRequest, ServiceResult, ServiceStream,
};
use std::sync::Arc;
use weft_core::{ConnectError, rpc::Handler, service::Owner};

fn local(handler: &Handler, context: &RequestContext) -> Result<Arc<Owner>, ConnectError> {
    handler.require_local(context)?;
    match handler {
        Handler::Owner { owner, .. } => Ok(owner.clone()),
        Handler::Scoped { .. } => Err(ConnectError::permission_denied(
            "route control requires an unscoped local endpoint",
        )),
        Handler::Client(_) => Err(ConnectError::unimplemented(
            "route control requires the owning native host",
        )),
    }
}

fn wire(lease: &super::RouteLease) -> RouteLease {
    let (endpoint, mixed_address) = match lease.endpoint {
        RouteEndpoint::Direct => ("direct", String::new()),
        RouteEndpoint::Mixed { address } => ("mixed", address.to_string()),
    };
    RouteLease {
        plugin_id: lease.plugin_id.clone(),
        request_id: lease.request_id.clone(),
        attempt: lease.attempt,
        lease_id: lease.lease_id.clone(),
        node_id: lease.node_id.clone(),
        node_revision: lease.node_revision.clone(),
        engine_generation: lease.engine_generation,
        endpoint: endpoint.to_owned(),
        mixed_address,
        ..Default::default()
    }
}

struct Service(Handler);

pub fn register(handler: Handler, router: connectrpc::Router) -> connectrpc::Router {
    let mut router = RouteServiceExt::register(Arc::new(Service(handler)), router);
    let limit = 1024 * 1024;
    for method in [
        "Acquire",
        "Release",
        "List",
        "Refresh",
        "SetEnabled",
        "PutPool",
    ] {
        router = router.with_route_limits(
            &format!("/weft.routes.v1.RouteService/{method}"),
            connectrpc::Limits::default()
                .with_max_request_body_size(limit)
                .with_max_message_size(limit)
                .with_element_memory_limit(limit * 2),
        );
    }
    router
}

impl RouteService for Service {
    async fn acquire(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, AcquireRouteRequest>,
    ) -> ServiceResult<ServiceStream<impl Encodable<RouteLeaseEvent> + Send + use<>>> {
        let owner = local(&self.0, &context)?;
        let request = request.to_owned_message();
        let selection = match request.selection.as_str() {
            "direct" if request.selection_id.is_empty() => RouteSelection::Direct,
            "node" => RouteSelection::Node(request.selection_id),
            "pool" => RouteSelection::Pool(request.selection_id),
            _ => return Err(ConnectError::invalid_argument("invalid route selection")),
        };
        let permit = super::routes(&owner)?
            .acquire(
                AcquireRoute {
                    plugin_id: request.plugin_id,
                    request_id: request.request_id,
                    attempt: request.attempt,
                    selection,
                },
                CancellationToken::new(),
            )
            .await
            .map_err(connect_error)?;
        let stream = async_stream::try_stream! {
            let cancellation = permit.cancellation();
            yield RouteLeaseEvent { lease: Some(wire(permit.lease())).into(), revoked: false, ..Default::default() };
            cancellation.cancelled().await;
            yield RouteLeaseEvent { lease: Some(wire(permit.lease())).into(), revoked: true, ..Default::default() };
            drop(permit);
        };
        let stream: ServiceStream<RouteLeaseEvent> = Box::pin(stream);
        Ok(Response::new(stream))
    }

    async fn release<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, RouteLeaseKey>,
    ) -> ServiceResult<impl Encodable<RouteResult> + Send + use<'a>> {
        let owner = local(&self.0, &context)?;
        super::routes(&owner)?
            .release(request.to_owned_message().lease_id)
            .await
            .map_err(connect_error)?;
        Ok(Response::new(RouteResult::default()))
    }

    async fn list<'a>(
        &'a self,
        context: RequestContext,
        _: ServiceRequest<'_, RouteListRequest>,
    ) -> ServiceResult<impl Encodable<RouteList> + Send + use<'a>> {
        let state = super::route_catalog(local(&self.0, &context)?.as_ref()).await?;
        Ok(Response::new(RouteList {
            nodes: state
                .active
                .nodes
                .into_iter()
                .map(|node| RouteNode {
                    name: super::subscription::public_name(&node, &state.active.subscriptions)
                        .unwrap_or_default()
                        .to_owned(),
                    id: node.id,
                    subscription_id: node.subscription_id,
                    revision: node.revision,
                    enabled: node.enabled,
                    ..Default::default()
                })
                .collect(),
            pools: state
                .active
                .pools
                .into_iter()
                .map(|pool| RoutePool {
                    id: pool.id,
                    node_ids: pool.node_ids,
                    selected_node: pool.selected_node,
                    ..Default::default()
                })
                .collect(),
            engine_generation: state.generation,
            candidate_pending: state.candidate.is_some(),
            direct_enabled: state.active.direct_enabled,
            ..Default::default()
        }))
    }

    async fn refresh<'a>(
        &'a self,
        context: RequestContext,
        _: ServiceRequest<'_, RefreshRouteRequest>,
    ) -> ServiceResult<impl Encodable<RouteResult> + Send + use<'a>> {
        local(&self.0, &context)?;
        // RefreshRouteRequest carries neither a route choice nor a lease.
        // Only the host can fetch through an explicitly selected, revocable route.
        Err::<Response<RouteResult>, _>(ConnectError::failed_precondition(
            "subscription refresh requires an explicit route",
        ))
    }

    async fn set_enabled<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, SetRouteEnabledRequest>,
    ) -> ServiceResult<impl Encodable<RouteResult> + Send + use<'a>> {
        let owner = local(&self.0, &context)?;
        let request = request.to_owned_message();
        super::routes(&owner)?
            .set_enabled(request.node_id, request.enabled)
            .await
            .map_err(connect_error)?;
        Ok(Response::new(RouteResult::default()))
    }

    async fn put_pool<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, RoutePool>,
    ) -> ServiceResult<impl Encodable<RouteResult> + Send + use<'a>> {
        let owner = local(&self.0, &context)?;
        let request = request.to_owned_message();
        super::routes(&owner)?
            .put_pool(super::RoutePool {
                id: request.id,
                node_ids: request.node_ids,
                selected_node: request.selected_node,
            })
            .await
            .map_err(connect_error)?;
        Ok(Response::new(RouteResult::default()))
    }
}
