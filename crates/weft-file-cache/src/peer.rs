use crate::{CacheError, CacheResult, lifetime::lock};
use http::header::AUTHORIZATION;
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::OnceCell;
use weft_core::{
    ConnectError, ErrorCode,
    client::Client,
    files::FileError,
    peer::{ATTEMPT_TIMEOUT, PeerScope, RouteError},
    transport::Transport,
};

/// The existing credentialed read connection. All mounted files share its
/// lifetime and, for a scoped peer, a single successful identity check.
#[derive(Clone)]
pub struct ReadPeer(Arc<Connection>);

struct Connection {
    client: Client,
    identity: Option<Expected>,
}

struct Expected {
    scope: PeerScope,
    node: String,
    state: Mutex<Verification>,
}

enum Verification {
    // Only current readers own an attempt. Dropping the last waiter cancels
    // it; a later read can then start a fresh attempt on the same client.
    Needed(Weak<OnceCell<CacheResult<()>>>),
    Verified,
}

impl From<Client> for ReadPeer {
    /// Already authorized under the caller's existing pairing contract.
    fn from(client: Client) -> Self {
        Self(Arc::new(Connection {
            client,
            identity: None,
        }))
    }
}

impl ReadPeer {
    /// Bind a particular HTTPS peer without performing I/O. The first cache
    /// miss must Identify this scope and node before any file RPC is sent.
    pub fn scoped(client: Client, scope: PeerScope, expected_node_id: String) -> CacheResult<Self> {
        scope
            .validate()
            .map_err(|_| CacheError::Invalid("invalid remote peer scope"))?;
        if expected_node_id.is_empty()
            || expected_node_id.len() > 128
            || !expected_node_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        {
            return Err(CacheError::Invalid("invalid expected remote node"));
        }
        let Some((Transport::Http(_), config)) = client.connection() else {
            return Err(CacheError::Invalid(
                "authenticated HTTPS read peer required",
            ));
        };
        let headers = config.default_headers();
        if config.base_uri().scheme_str() != Some("https")
            || !headers.get(AUTHORIZATION).is_some_and(|value| {
                value.is_sensitive() && value.as_bytes().starts_with(b"Bearer ")
            })
            || headers.contains_key("x-weft-pair")
            || headers.contains_key("x-weft-remote")
        {
            return Err(CacheError::Invalid(
                "authenticated HTTPS read peer required",
            ));
        }
        Ok(Self(Arc::new(Connection {
            client,
            identity: Some(Expected {
                scope,
                node: expected_node_id,
                state: Mutex::new(Verification::Needed(Weak::new())),
            }),
        })))
    }

    pub(crate) fn client(&self) -> &Client {
        &self.0.client
    }

    pub async fn close(&self) {
        self.client().close().await;
    }

    pub(crate) async fn verify(&self) -> CacheResult<()> {
        let Some(expected) = &self.0.identity else {
            return Ok(());
        };
        let attempt = {
            let mut state = lock(&expected.state);
            let Verification::Needed(pending) = &mut *state else {
                return Ok(());
            };
            match pending.upgrade().filter(|cell| cell.get().is_none()) {
                Some(active) => active,
                None => {
                    let next = Arc::new(OnceCell::new());
                    *pending = Arc::downgrade(&next);
                    next
                }
            }
        };
        attempt
            .get_or_init(|| async {
                let identity = weft_core::timeout(
                    ATTEMPT_TIMEOUT,
                    self.client().peer_identity(expected.scope.clone()),
                )
                .await
                .map_err(|_| failure(RouteError::Timeout))?
                .map_err(|error| match error.code {
                    ErrorCode::Unauthenticated => failure(RouteError::Unauthenticated),
                    ErrorCode::PermissionDenied => failure(RouteError::ScopeMismatch),
                    ErrorCode::DeadlineExceeded => failure(RouteError::Timeout),
                    _ => failure(RouteError::Unavailable),
                })?;
                if identity.app_id != expected.scope.app_id
                    || identity.workspace_id != expected.scope.workspace_id
                {
                    return Err(failure(RouteError::ScopeMismatch));
                }
                if identity.node_id != expected.node {
                    return Err(failure(RouteError::NodeMismatch));
                }
                if identity.service_generation.is_empty() {
                    return Err(failure(RouteError::GenerationMismatch));
                }
                *lock(&expected.state) = Verification::Verified;
                Ok(())
            })
            .await
            .clone()
    }
}

// Keep the normal file RPC error surface and carry the local, redacted route
// cause. A peer denying a read must not poison an otherwise healthy mount.
fn failure(reason: RouteError) -> CacheError {
    let error = match reason {
        RouteError::Unauthenticated => {
            ConnectError::unauthenticated("read peer authentication failed")
        }
        RouteError::ScopeMismatch | RouteError::NodeMismatch | RouteError::GenerationMismatch => {
            ConnectError::permission_denied("read peer identity rejected")
        }
        RouteError::Timeout => ConnectError::deadline_exceeded("read peer identity timed out"),
        _ => ConnectError::unavailable("read peer identity unavailable"),
    };
    FileError::Remote(error.with_source(IdentifyFailure(reason))).into()
}

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub(crate) struct IdentifyFailure(pub RouteError);
