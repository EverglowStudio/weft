//! Register on the existing authenticated host router, then use
//! `weft_core::rpc::configured_service`. No listener or scheduler is owned here.
use crate::{
    api as p,
    wire::{Reply, Wire},
    *,
};
use connectrpc::{
    ConnectError, Encodable, RequestContext, Response, ServiceRequest, ServiceResult,
};
use std::sync::Arc;

pub type Authorizer =
    Arc<dyn Fn(&RequestContext) -> std::result::Result<(), ConnectError> + Send + Sync>;

pub struct Rpc {
    service: Arc<dyn MountService>,
    authorize: Authorizer,
}
impl Rpc {
    pub fn new(service: Arc<dyn MountService>, authorize: Authorizer) -> Self {
        Self { service, authorize }
    }
}

/// Each endpoint has the same bounded frame limit. Authorization is mandatory,
/// including CompleteCallback; loopback origin alone is not authentication.
pub fn register(
    service: Arc<dyn MountService>,
    authorize: Authorizer,
    router: connectrpc::Router,
) -> connectrpc::Router {
    use p::MountServiceExt;
    let mut router = Arc::new(Rpc::new(service, authorize)).register(router);
    for method in [
        "GetRoot",
        "Bootstrap",
        "NativeReady",
        "Attach",
        "Detach",
        "Disconnect",
        "Synchronize",
        "Statistics",
        "WatchLiveDirectories",
        "Lookup",
        "Get",
        "Page",
        "BeginDirectory",
        "EndDirectory",
        "Readlink",
        "SetAttributes",
        "GetXattr",
        "ListXattrs",
        "SetXattr",
        "Open",
        "Read",
        "Write",
        "Truncate",
        "Flush",
        "Close",
        "Reclaim",
        "Create",
        "Rename",
        "Remove",
        "CaptureCallback",
        "CallbackTicket",
        "BeginCallback",
        "CompleteCallback",
    ] {
        router = router.with_route_limits(
            &format!("/weft.mount.v1.MountService/{method}"),
            connectrpc::Limits::default()
                .with_max_request_body_size(MAX_MESSAGE_BYTES)
                .with_max_message_size(MAX_MESSAGE_BYTES)
                .with_element_memory_limit(MAX_MESSAGE_BYTES * 2),
        );
    }
    router
}

macro_rules! unary {
    ($method:ident, $request:ident, $domain:ty, $response:ident) => {
        async fn $method<'a>(
            &'a self,
            context: RequestContext,
            request: ServiceRequest<'_, p::$request>,
        ) -> ServiceResult<impl Encodable<p::$response> + Send + use<'a>> {
            (self.authorize)(&context)?;
            let result = match <$domain>::decode(request.to_owned_message()) {
                Ok(request) => match crate::client::Validate::validate(&request) {
                    Ok(()) => self.service.$method(request).await,
                    Err(error) => Err(error),
                },
                Err(error) => Err(error),
            };
            Ok(Response::new(p::$response::pack(result)))
        }
    };
}
impl p::MountService for Rpc {
    unary!(get_root, MountKey, String, SnapshotReply);
    unary!(
        bootstrap,
        BootstrapRequest,
        BootstrapRequest,
        MountInfoReply
    );
    unary!(native_ready, MountSession, MountSession, UnitReply);
    unary!(attach, AttachRequest, AttachRequest, MountInfoReply);
    unary!(detach, MountSession, MountSession, UnitReply);
    unary!(disconnect, MountSession, MountSession, UnitReply);
    unary!(synchronize, MountSession, MountSession, UnitReply);
    unary!(statistics, MountSession, MountSession, StatisticsReply);
    unary!(
        watch_live_directories,
        WatchLiveDirectoriesRequest,
        WatchLiveDirectoriesRequest,
        LiveDirectoryChangesReply
    );
    unary!(lookup, LookupRequest, LookupRequest, SnapshotReply);
    unary!(get, ItemRequest, ItemRequest, SnapshotReply);
    unary!(page, PageRequest, PageRequest, PageReply);
    unary!(
        begin_directory,
        BeginDirectoryRequest,
        BeginDirectoryRequest,
        DirectoryLeaseReply
    );
    unary!(
        end_directory,
        EndDirectoryRequest,
        EndDirectoryRequest,
        UnitReply
    );
    unary!(readlink, ItemRequest, ItemRequest, StringReply);
    unary!(
        set_attributes,
        SetAttributesRequest,
        SetAttributesRequest,
        SnapshotReply
    );
    unary!(get_xattr, XattrRequest, XattrRequest, BytesReply);
    unary!(list_xattrs, ItemRequest, ItemRequest, NamesReply);
    unary!(set_xattr, SetXattrRequest, SetXattrRequest, SnapshotReply);
    unary!(open, OpenRequest, OpenRequest, OpenReply);
    unary!(read, ReadRequest, ReadRequest, ReadReply);
    unary!(write, WriteRequest, WriteRequest, WriteReply);
    unary!(truncate, TruncateRequest, TruncateRequest, SnapshotReply);
    unary!(flush, HandleRequest, HandleRequest, SnapshotReply);
    unary!(close, HandleRequest, HandleRequest, UnitReply);
    unary!(reclaim, ReclaimRequest, ReclaimRequest, UnitReply);
    unary!(create, CreateRequest, CreateRequest, MutationReply);
    unary!(rename, RenameRequest, RenameRequest, MutationReply);
    unary!(remove, RemoveRequest, RemoveRequest, MutationReply);
    unary!(
        capture_callback,
        CaptureCallbackRequest,
        CaptureCallbackRequest,
        OptionalTicketReply
    );
    unary!(
        callback_ticket,
        CallbackTicketRequest,
        CallbackTicketRequest,
        TicketReply
    );
    unary!(
        begin_callback,
        BeginCallbackRequest,
        BeginCallbackRequest,
        DeliveryReply
    );
    unary!(
        complete_callback,
        CompleteCallbackRequest,
        CompleteCallbackRequest,
        UnitReply
    );
}
