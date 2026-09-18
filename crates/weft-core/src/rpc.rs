//! The generated Connect dispatcher and direct clients share the same Rust service.
use crate::{client::Client, service::Owner};
use connectrpc::{ConnectError, RequestContext};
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
pub type Service = connectrpc::ConnectRpcService<connectrpc::Router>;

/// Method metadata belongs to registered services, not to the byte transport.
pub const STREAMING_METHODS: &[&str] = &[
    "/weft.documents.v1.DocumentService/Watch",
    "/weft.documents.v1.DocumentService/WatchCatalog",
    "/weft.documents.v1.DocumentService/WatchPeer",
    "/weft.jobs.v1.JobService/Watch",
    "/weft.items.v1.ItemService/Watch",
    "/weft.items.v1.ItemService/WatchPeer",
    "/weft.items.v1.ItemService/WatchFile",
];

pub fn router(handler: Handler) -> connectrpc::Router {
    let handler = Arc::new(handler);
    let router = crate::proto::weft::documents::v1::DocumentServiceExt::register(
        handler.clone(),
        connectrpc::Router::new(),
    );
    let router = crate::proto::weft::jobs::v1::JobServiceExt::register(handler.clone(), router);
    crate::proto::weft::items::v1::ItemServiceExt::register(handler, router)
}
pub fn service(handler: Handler) -> Service {
    configured_service(router(handler))
}
/// Apply platform limits and stream deadlines to an application-composed router.
pub fn configured_service(router: connectrpc::Router) -> Service {
    connectrpc::ConnectRpcService::new(router)
        .with_limits(
            connectrpc::Limits::default()
                .with_max_request_body_size(crate::items::MAX_ITEM_MESSAGE)
                .with_max_message_size(crate::items::MAX_ITEM_MESSAGE)
                .with_element_memory_limit(crate::items::MAX_ITEM_MESSAGE * 2),
        )
        .with_deadline_policy(connectrpc::DeadlinePolicy::new().with_enforce_on_streams(true))
}
