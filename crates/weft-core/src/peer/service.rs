use super::{PeerScope, RouteError, component};
use crate::{
    ConnectError,
    client::{Backend, Client},
    proto::weft::peers::v1::{self as wire, IdentifyRequest, PeerIdentity, PeerServiceExt},
    service::Owner,
};
use connectrpc::{RequestContext, Response, ServiceRequest, ServiceResult};
use std::sync::Arc;

/// One service incarnation, shared by the authenticated router and Bonjour
/// publisher. Recreate it when restarting the listener, not for each request.
#[derive(Clone)]
pub struct PeerService {
    owner: Arc<Owner>,
    identity: PeerIdentity,
}

impl PeerService {
    pub fn new(owner: Arc<Owner>, scope: PeerScope) -> Result<Self, RouteError> {
        Self::with_generation(owner, scope, uuid::Uuid::now_v7().to_string())
    }

    pub fn with_generation(
        owner: Arc<Owner>,
        scope: PeerScope,
        generation: String,
    ) -> Result<Self, RouteError> {
        scope.validate()?;
        component(owner.identity())?;
        component(&generation)?;
        Ok(Self {
            identity: PeerIdentity {
                app_id: scope.app_id,
                workspace_id: scope.workspace_id,
                node_id: owner.identity().to_owned(),
                service_generation: generation,
                ..Default::default()
            },
            owner,
        })
    }

    pub fn identity(&self) -> PeerIdentity {
        self.identity.clone()
    }

    /// Mount only behind `lan::serve_lan_service` or the existing authenticated
    /// loopback/reverse-proxy boundary. The RPC itself does not authenticate TLS.
    pub fn register(&self, router: connectrpc::Router) -> connectrpc::Router {
        PeerServiceExt::register(Arc::new(self.clone()), router)
    }

    pub fn bonjour_txt(&self) -> Vec<u8> {
        let mut record = Vec::new();
        for (key, value) in [
            ("app", &self.identity.app_id),
            ("workspace", &self.identity.workspace_id),
            ("node", &self.identity.node_id),
            ("generation", &self.identity.service_generation),
        ] {
            let field = format!("{key}={value}");
            record.push(field.len() as u8);
            record.extend_from_slice(field.as_bytes());
        }
        record
    }
}

#[allow(refining_impl_trait)]
impl wire::PeerService for PeerService {
    async fn identify(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, IdentifyRequest>,
    ) -> ServiceResult<PeerIdentity> {
        self.owner.ensure_open()?;
        // Never let a proxy header turn this identity probe into an arbitrary
        // target probe, even on a local application-composed router.
        if ctx.header("x-weft-pair").is_some() || ctx.header("x-weft-remote").is_some() {
            return Err(ConnectError::permission_denied("peer identity is local"));
        }
        let request = request.to_owned_message();
        if request.app_id != self.identity.app_id
            || request.workspace_id != self.identity.workspace_id
        {
            return Err(ConnectError::permission_denied("peer scope mismatch"));
        }
        Ok(Response::new(self.identity.clone()))
    }
}

impl Client {
    pub async fn peer_identity(&self, scope: PeerScope) -> Result<PeerIdentity, ConnectError> {
        scope
            .validate()
            .map_err(|_| ConnectError::invalid_argument("invalid peer scope"))?;
        self.run(async {
            let Backend::Rpc(rpc) = &self.backend else {
                return Err(ConnectError::failed_precondition(
                    "direct peer identity requires a PeerService incarnation",
                ));
            };
            let mut config = rpc.config().clone();
            config = config.with_default_max_message_size(2048);
            Ok(wire::PeerServiceClient::new(rpc.transport.clone(), config)
                .identify(IdentifyRequest {
                    app_id: scope.app_id,
                    workspace_id: scope.workspace_id,
                    ..Default::default()
                })
                .await?
                .into_owned())
        })
        .await
    }
}
