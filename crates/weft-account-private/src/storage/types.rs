use serde::{Deserialize, Serialize};
use weft_storage::items::ItemSpaceKey;

pub const MAX_PAYLOAD_BYTES: usize = 64 * 1024;
pub const MAX_CLOCK_WRITERS: usize = 128;
pub const MAX_CANDIDATES: usize = 16;
pub const MAX_STATE_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_PAGE_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_PAGE_ENTRIES: usize = 16;
pub const MAX_RESOURCES: usize = 16;
pub const MAX_MEMBERS: usize = 64;
pub const MAX_COMMANDS: usize = 8192;

pub type PrivateResult<T> = Result<T, PrivateError>;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PrivateError {
    #[error("invalid account-private input")]
    Invalid,
    #[error("account-private capacity exceeded")]
    Capacity,
    #[error("account-private revision conflict")]
    Conflict,
    #[error("account-private immutable binding mismatch")]
    BindingMismatch,
    #[error("account-private capability denied")]
    PermissionDenied,
    #[error("account-private scope or binding not found")]
    NotFound,
    #[error("account-private transition is not permitted in this phase")]
    InvalidPhase,
    #[error("account-private replica is bootstrapping")]
    Bootstrapping,
    #[error("account-private command id was reused with different input")]
    CommandMismatch,
    #[error("account-private database schema is invalid")]
    Schema,
    #[error("account-private database operation failed")]
    Database,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccountPrivateScope {
    pub space: ItemSpaceKey,
    /// Canonical UUID text, shared by every replica of this account.
    pub account_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccountBinding {
    pub provider: String,
    pub remote_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrivateKey {
    pub scope: AccountPrivateScope,
    pub resource: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Dot {
    pub writer: u64,
    /// Positive exclusive Loro version-vector end, at most i32::MAX.
    pub counter: u32,
}

pub type Clock = Vec<Dot>;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Candidate {
    pub dot: Dot,
    pub delete_clock_seen: Clock,
    pub payload: Vec<u8>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrivateState {
    pub key: PrivateKey,
    pub binding: AccountBinding,
    pub clock: Clock,
    pub delete_clock: Clock,
    pub candidates: Vec<Candidate>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PrivatePhase {
    Missing,
    Ready,
    Conflict,
    Deleted,
    Bootstrapping,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScopeInitialization {
    Original,
    Bootstrap,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalPrivateView {
    pub revision: u64,
    pub phase: PrivatePhase,
    pub state: PrivateState,
    pub publication: Option<PrivateCursor>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrivateMetadata {
    pub key: PrivateKey,
    pub binding: AccountBinding,
    pub revision: u64,
    pub phase: PrivatePhase,
    pub publication: Option<PrivateCursor>,
}

impl LocalPrivateView {
    /// Returns credentials only when all causal candidates agree.
    pub fn ready_payload(&self) -> Option<&[u8]> {
        (self.phase == PrivatePhase::Ready)
            .then(|| self.state.candidates.first().map(|c| c.payload.as_slice()))
            .flatten()
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "payload", rename_all = "snake_case")]
pub enum PrivateIntent {
    Put(Vec<u8>),
    Resolve(Vec<u8>),
    Delete,
    Restore(Vec<u8>),
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrivateWrite {
    pub key: PrivateKey,
    pub command_id: String,
    pub expected_revision: u64,
    pub intent: PrivateIntent,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrivateCursor {
    pub epoch: String,
    pub position: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrivateWriteReceipt {
    pub revision: u64,
    pub phase: PrivatePhase,
    pub publication: Option<PrivateCursor>,
    pub changed: bool,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrivateEntry {
    pub state: PrivateState,
    pub position: u64,
    pub digest: String,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrivatePage {
    pub scope: AccountPrivateScope,
    pub binding: AccountBinding,
    pub entries: Vec<PrivateEntry>,
    pub through: PrivateCursor,
    pub head: PrivateCursor,
    pub reset: bool,
    pub has_more: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrivateAck {
    pub key: PrivateKey,
    pub cursor: PrivateCursor,
    pub digest: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AckOutcome {
    Confirmed,
    Superseded,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrivateReceiveReceipt {
    /// Receiving database's scope epoch, used to invalidate obsolete confirmations.
    pub receiver_epoch: String,
    pub through: PrivateCursor,
    pub acknowledgements: Vec<PrivateAck>,
    pub changed: bool,
}

/// Transport input. Possession of these strings is not a principal.
#[derive(Clone, Serialize, Deserialize)]
pub struct PrivateAuthorization {
    pub grant_id: String,
    pub token: String,
}

pub(crate) fn valid_bearer(token: &str) -> bool {
    (32..=512).contains(&token.len())
        && token
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-._~+/=".contains(&b))
}

/// Constructed only by Store authentication against this database's grant.
/// Every authorized operation rechecks its revision in the same transaction.
pub struct PrivatePrincipal {
    pub(super) grant_id: String,
    pub(super) grant_revision: u64,
    pub(super) peer_id: String,
    pub(super) scope: AccountPrivateScope,
    pub(super) binding: AccountBinding,
    pub(super) resources: Vec<String>,
}

impl PrivatePrincipal {
    pub fn peer_id(&self) -> &str {
        &self.peer_id
    }
    pub fn scope(&self) -> &AccountPrivateScope {
        &self.scope
    }
    pub fn binding(&self) -> &AccountBinding {
        &self.binding
    }
    pub fn resources(&self) -> &[String] {
        &self.resources
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrivateGrantRequest {
    pub scope: AccountPrivateScope,
    pub binding: AccountBinding,
    pub peer_id: String,
    pub resources: Vec<String>,
}

#[derive(Clone)]
pub struct IssuedPrivateGrant {
    pub grant_id: String,
    pub token: String,
    pub audience: String,
    pub revision: u64,
}

/// Receiver-admin admission. The Identify space is independent of the account space.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrivatePullBinding {
    pub binding_id: String,
    pub destination_node: String,
    pub source_node: String,
    pub source_space: ItemSpaceKey,
    pub scope: AccountPrivateScope,
    pub binding: AccountBinding,
    pub resources: Vec<String>,
}

/// The trusted issuer's original request and its corresponding grant receipt.
/// The existing bearer receipt alone does not identify its intended peer.
#[derive(Clone)]
pub struct PrivatePullGrant {
    pub request: PrivateGrantRequest,
    pub issued: IssuedPrivateGrant,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrivatePullResult {
    pub through: PrivateCursor,
    /// Last committed entries, one per admitted resource, including on empty polls.
    pub applied: Vec<PrivateAck>,
    /// Also true when the source superseded an entry before confirming it.
    pub has_more: bool,
    pub acknowledgements: Vec<AckOutcome>,
    pub changed: bool,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct PrivatePairBinding {
    /// Stable local UUID used for bounded binding enumeration.
    pub binding_id: String,
    /// Address space of the original Library Pair; independent of private scope.
    pub pair_space: ItemSpaceKey,
    pub pairing_id: String,
    pub scope: AccountPrivateScope,
    pub binding: AccountBinding,
    pub expected_remote_node: String,
    pub authorization: PrivateAuthorization,
    pub resources: Vec<String>,
    pub enabled: bool,
    pub revision: u64,
}

/// Host-verified fixed route identity used when admitting a private pair binding
/// for a `RouteSession::open_fixed_with_item_sync` peer that is intentionally
/// absent from `weft_pairing`. Deliberately does not implement `Deserialize` so
/// untrusted RPC input cannot supply a trusted route.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TrustedFixedRoute {
    pub pair_space: ItemSpaceKey,
    pub pairing_id: String,
    pub expected_remote_node: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PrivateSyncStatus {
    LocalOnly,
    Pending,
    Synced,
    Bootstrapping,
    PermissionDenied,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrivateProgress {
    pub scope: AccountPrivateScope,
    pub peer_id: String,
    pub resource: String,
    pub initialized: bool,
    pub remote_checkpoint: Option<PrivateCursor>,
    pub acknowledged: Option<PrivateCursor>,
    pub acknowledged_digest: Option<String>,
    pub status: PrivateSyncStatus,
}
