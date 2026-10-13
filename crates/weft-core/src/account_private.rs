//! Account-private replication uses the Item service, existing actor and lease.
//! A Library bearer authorizes the transport only, never an account resource.
mod client;
pub(crate) mod sync;
mod transaction;
pub(crate) mod wire;
pub use client::PrivateClient;
pub use transaction::PrivateRollbackError;
pub use weft_storage::account_private::*;

use crate::{ConnectError, rpc::Handler, service::Owner};
use connectrpc::RequestContext;
use std::sync::Arc;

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

impl Handler {
    pub(crate) fn private_context(
        &self,
        ctx: &RequestContext,
    ) -> Result<(Arc<Owner>, PrivateAuthorization), ConnectError> {
        let Self::AccountPrivateOwner {
            owner, authorizer, ..
        } = self
        else {
            return Err(denied());
        };
        // Run the original transport gate before inspecting account input.
        authorizer(ctx).map_err(|_| denied())?;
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
            owner.clone(),
            PrivateAuthorization {
                grant_id: grant_id.into(),
                token: token.into(),
            },
        ))
    }
}
