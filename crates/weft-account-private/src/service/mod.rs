//! Account-private replication shares the host actor and authenticated peer connection.
//! A Library bearer authorizes the transport only, never an account resource.
mod client;
mod rpc;
mod sync;
pub use sync::PrivateSyncExtension;
mod transaction;
pub(crate) mod wire;
use crate::storage::*;
pub use client::PrivateClient;
pub use transaction::{
    PrivateRollbackError, private_issue_grant, private_pair_put, private_progress,
    private_revoke_grant,
};

use connectrpc::RequestContext;
use std::sync::Arc;
use weft_core::{ConnectError, service::Owner};

pub const CAPABILITY_HEADER: &str = "x-weft-account-capability";
/// The storage page is at most 4 MiB; JSON also needs base64 and structural room.
pub const MAX_PRIVATE_MESSAGE: usize = 6 * 1024 * 1024;

#[derive(Clone, Debug)]
pub struct PagePrivate {
    pub scope: AccountPrivateScope,
    pub binding: AccountBinding,
    pub resources: Vec<String>,
    pub after: Option<PrivateCursor>,
    pub limit: usize,
}

#[derive(Clone, Debug)]
pub struct AckPrivate {
    pub scope: AccountPrivateScope,
    pub binding: AccountBinding,
    pub acknowledgements: Vec<PrivateAck>,
}

pub fn error(value: PrivateError) -> ConnectError {
    use PrivateError::*;
    let mapped = match value {
        Invalid => ConnectError::invalid_argument(value.to_string()),
        Capacity => ConnectError::resource_exhausted(value.to_string()),
        Conflict | CommandMismatch => ConnectError::aborted(value.to_string()),
        PermissionDenied | BindingMismatch => denied(),
        NotFound => ConnectError::not_found(value.to_string()),
        InvalidPhase | Bootstrapping | Schema => {
            ConnectError::failed_precondition(value.to_string())
        }
        Database => ConnectError::unavailable(value.to_string()),
    };
    mapped.with_source(value)
}

/// Reuse the host's already-loaded transport authorizer. The durable account
/// grant is checked separately, in the same transaction as each data operation.
pub type Authorizer = Arc<dyn Fn(&RequestContext) -> Result<(), ConnectError> + Send + Sync>;

pub(crate) fn denied() -> ConnectError {
    ConnectError::permission_denied("account-private access denied")
}

pub struct PrivateService {
    owner: Arc<Owner>,
    authorizer: Authorizer,
}

impl PrivateService {
    pub fn register(
        owner: Arc<Owner>,
        authorizer: Authorizer,
        router: connectrpc::Router,
    ) -> connectrpc::Router {
        use crate::proto::weft::account_private::v1::AccountPrivateServiceExt;
        let mut router =
            AccountPrivateServiceExt::register(Arc::new(Self { owner, authorizer }), router);
        for method in ["PrivatePage", "PrivateReceive", "PrivateAck"] {
            router = router.with_route_limits(
                &format!("/weft.account_private.v1.AccountPrivateService/{method}"),
                connectrpc::Limits::default()
                    .with_max_request_body_size(MAX_PRIVATE_MESSAGE)
                    .with_max_message_size(MAX_PRIVATE_MESSAGE)
                    .with_element_memory_limit(MAX_PRIVATE_MESSAGE * 2),
            );
        }
        router
    }

    pub(crate) fn private_context(
        &self,
        ctx: &RequestContext,
    ) -> Result<(Arc<Owner>, PrivateAuthorization), ConnectError> {
        // Run the original transport gate before inspecting account input.
        (self.authorizer)(ctx).map_err(|_| denied())?;
        if ctx.headers().contains_key("x-weft-remote") || ctx.headers().contains_key("x-weft-pair")
        {
            return Err(denied());
        }
        let mut values = ctx.headers().get_all(CAPABILITY_HEADER).iter();
        let value = values.next().ok_or_else(denied)?;
        if values.next().is_some() {
            return Err(denied());
        }
        let value = value.to_str().map_err(|_| denied())?;
        let (grant_id, token) = value.split_once(':').ok_or_else(denied)?;
        if uuid::Uuid::parse_str(grant_id).is_err()
            || !(32..=512).contains(&token.len())
            || !token
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-._~+/=".contains(&b))
        {
            return Err(denied());
        }
        // The storage authorization DTO deliberately has no Debug implementation.
        Ok((
            self.owner.clone(),
            PrivateAuthorization {
                grant_id: grant_id.into(),
                token: token.into(),
            },
        ))
    }
}
