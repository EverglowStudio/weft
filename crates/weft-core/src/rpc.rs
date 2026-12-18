//! The generated Connect dispatcher and direct clients share the same Rust service.
use crate::{client::Client, items::ItemSpaceKey, service::Owner};
use connectrpc::{ConnectError, RequestContext};
use std::sync::Arc;

/// Per-request authorization hook validating whether the caller is allowed to
/// access or mutate the target `ItemSpaceKey` (`app_id`, `workspace_id`).
pub type ItemSpaceAuthorizer =
    Arc<dyn Fn(&RequestContext, &ItemSpaceKey) -> Result<(), ConnectError> + Send + Sync>;

#[derive(Clone)]
pub enum Handler {
    Owner {
        owner: Arc<Owner>,
        allow_proxy: bool,
    },
    /// The bridge only holds a client; remote routing headers must reach the daemon through local IPC.
    Client(Client),
    /// Wraps a handler and enforces space authorization on every scoped RPC before dispatch.
    Scoped {
        handler: Box<Handler>,
        authorize: ItemSpaceAuthorizer,
    },
}
impl Handler {
    /// Enforce `authorize` on every space-scoped RPC before dispatch.
    /// Stacking multiple authorizers composes them fail-closed.
    pub fn with_space_authorizer(self, authorize: ItemSpaceAuthorizer) -> Self {
        Self::Scoped {
            handler: Box::new(self),
            authorize,
        }
    }

    /// Construct an `Owner` handler enforcing `authorize` on every space-scoped RPC.
    pub fn scoped_owner(
        owner: Arc<Owner>,
        allow_proxy: bool,
        authorize: ItemSpaceAuthorizer,
    ) -> Self {
        Self::Owner { owner, allow_proxy }.with_space_authorizer(authorize)
    }

    /// Construct an `Owner` handler restricted to a single `(app_id, workspace_id)` space.
    /// Empty `app_id` or `workspace_id` fails closed and denies every request.
    pub fn for_workspace(
        owner: Arc<Owner>,
        allow_proxy: bool,
        app_id: impl Into<String>,
        workspace_id: impl Into<String>,
    ) -> Self {
        let expected_app_id = app_id.into();
        let expected_workspace_id = workspace_id.into();
        Self::scoped_owner(
            owner,
            allow_proxy,
            Arc::new(move |_ctx, space| {
                if expected_app_id.is_empty()
                    || expected_workspace_id.is_empty()
                    || space.app_id != expected_app_id
                    || space.workspace_id != expected_workspace_id
                {
                    return Err(ConnectError::permission_denied(
                        "item space is not authorized for this endpoint",
                    ));
                }
                Ok(())
            }),
        )
    }

    /// Return the underlying `Owner` when this handler directly owns a local store.
    pub fn owner(&self) -> Option<&Arc<Owner>> {
        let mut current = self;
        loop {
            match current {
                Self::Owner { owner, .. } => return Some(owner),
                Self::Client(_) => return None,
                Self::Scoped { handler, .. } => current = handler,
            }
        }
    }

    pub(crate) fn is_scoped(&self) -> bool {
        matches!(self, Self::Scoped { .. })
    }

    /// Verify that `ctx` is authorized to access `space`.
    /// Fails closed if any attached authorizer rejects the request or if `space` has an empty component.
    pub fn authorize_space(
        &self,
        ctx: &RequestContext,
        space: &ItemSpaceKey,
    ) -> Result<(), ConnectError> {
        let mut current = self;
        let mut scoped = false;
        while let Self::Scoped { handler, authorize } = current {
            scoped = true;
            (authorize)(ctx, space)?;
            current = handler;
        }
        if scoped && (space.app_id.is_empty() || space.workspace_id.is_empty()) {
            return Err(ConnectError::permission_denied(
                "item space is not authorized for this endpoint",
            ));
        }
        Ok(())
    }

    pub fn require_local(&self, ctx: &RequestContext) -> Result<(), ConnectError> {
        let mut current = self;
        while let Self::Scoped { handler, .. } = current {
            current = handler;
        }
        if matches!(
            current,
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
        let mut current = self;
        while let Self::Scoped { handler, .. } = current {
            current = handler;
        }
        let client = match current {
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
            Self::Scoped { .. } => unreachable!("loop unwrapped all Scoped layers"),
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
            self.authorize_space(
                ctx,
                &ItemSpaceKey {
                    app_id: parts[0].to_owned(),
                    workspace_id: parts[1].to_owned(),
                },
            )?;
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
/// Select a codec-specific body budget before Connect reads or decompresses bytes.
/// Other routes retain the organization/service budget, including composed routers.
#[derive(Clone)]
pub struct Service {
    inner: connectrpc::ConnectRpcService<connectrpc::Router>,
}

pub(crate) fn message_limit(uri: &http::Uri, headers: &http::HeaderMap) -> usize {
    if uri.path().starts_with("/weft.items.v1.ItemService/Body") {
        let codec = headers
            .get(http::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .and_then(connectrpc::CodecFormat::from_content_type)
            .unwrap_or(connectrpc::CodecFormat::Proto);
        crate::items::item_body_message_limit(codec)
    } else {
        crate::items::MAX_ITEM_MESSAGE
    }
}

impl<B> tower::Service<http::Request<B>> for Service
where
    B: http_body::Body<Data = bytes::Bytes> + Send + 'static,
    B::Error: std::error::Error + Send + Sync + 'static,
{
    type Response = <connectrpc::ConnectRpcService<connectrpc::Router> as tower::Service<
        http::Request<B>,
    >>::Response;
    type Error = std::convert::Infallible;
    type Future = <connectrpc::ConnectRpcService<connectrpc::Router> as tower::Service<
        http::Request<B>,
    >>::Future;

    fn poll_ready(
        &mut self,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }
    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        let limit = message_limit(request.uri(), request.headers());
        let mut service = self.inner.clone().with_limits(
            connectrpc::Limits::default()
                .with_max_request_body_size(limit)
                .with_max_message_size(limit)
                .with_element_memory_limit(if limit == crate::items::MAX_ITEM_MESSAGE {
                    limit * 2
                } else {
                    crate::items::MAX_ITEM_BODY_PROTO_MESSAGE * 2
                }),
        );
        tower::Service::call(&mut service, request)
    }
}

/// Method metadata belongs to registered services, not to the byte transport.
pub const STREAMING_METHODS: &[&str] = &[
    "/weft.items.v1.ItemService/Watch",
    "/weft.items.v1.ItemService/BodyWatch",
    "/weft.items.v1.ItemService/WatchPeer",
    "/weft.items.v1.ItemService/WatchFile",
];

pub fn router(handler: Handler) -> connectrpc::Router {
    let handler = Arc::new(handler);
    let router = crate::proto::weft::items::v1::ItemServiceExt::register(
        handler.clone(),
        connectrpc::Router::new(),
    );
    let mut router = crate::proto::weft::relay::v1::RelayServiceExt::register(handler, router);
    for method in ["Submit", "Query", "Pull", "Acknowledge", "Withdraw"] {
        router = router.with_route_limits(
            &format!("/weft.relay.v1.RelayService/{method}"),
            connectrpc::Limits::default()
                .with_max_request_body_size(crate::relay::MAX_RELAY_MESSAGE_BYTES)
                .with_max_message_size(crate::relay::MAX_RELAY_MESSAGE_BYTES)
                .with_element_memory_limit(crate::relay::MAX_RELAY_MESSAGE_BYTES * 2),
        );
    }
    router
}
pub fn service(handler: Handler) -> Service {
    configured_service(router(handler))
}
/// Apply platform limits and stream deadlines to an application-composed router.
pub fn configured_service(router: connectrpc::Router) -> Service {
    Service {
        inner: connectrpc::ConnectRpcService::new(router)
            .with_limits(
                connectrpc::Limits::default()
                    .with_max_request_body_size(crate::items::MAX_ITEM_MESSAGE)
                    .with_max_message_size(crate::items::MAX_ITEM_MESSAGE)
                    .with_element_memory_limit(crate::items::MAX_ITEM_MESSAGE * 2),
            )
            .with_deadline_policy(connectrpc::DeadlinePolicy::new().with_enforce_on_streams(true)),
    }
}
